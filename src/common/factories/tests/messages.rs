use super::*;
use crate::{
  common::helpers::{CommentEventPointer, CommentPointer},
  factory::{MetaTagOptions, UnsignedEvent},
  helpers as core,
};
use op::gift_wrap;

#[tokio::test]
async fn note_threads_preserve_roots_and_omit_mention_notifications() {
  let blank = NoteFactory::create("").await.unwrap();
  assert_eq!(blank.kind, 1);
  assert!(blank.content.is_empty() && blank.tags.is_empty());
  let plain = NoteFactory::create("Hello").await.unwrap();
  assert_eq!(plain.content, "Hello");
  assert!(plain.tags.is_empty());
  let mentioned = NoteFactory::create("")
    .mention(ProfilePointer {
      pubkey: "alice".into(),
      relays: vec!["wss://relay.example.com".into()],
    })
    .text("Hello #world", Default::default())
    .await
    .unwrap();
  assert_eq!(mentioned.content, "Hello #world");
  assert_eq!(
    mentioned.tags,
    tags![["p", "alice", "wss://relay.example.com"], ["t", "world"]]
  );
  let mut parent = event(1);
  let reply = NoteFactory::reply(&parent, "first").await.unwrap();
  assert_eq!(
    reply.tags,
    tags![
      ["e", parent.id, "", "root", parent.pubkey],
      ["e", parent.id, "", "reply", parent.pubkey],
      ["p", parent.pubkey]
    ]
  );
  parent.tags = tags![
    ["e", "c".repeat(64), "", "root", "d".repeat(64)],
    ["p", "d".repeat(64)],
    ["p", "mention", "", "mention"],
    ["p", parent.pubkey]
  ];
  let nested = NoteFactory::reply(&parent, "second")
    .alt("reply")
    .await
    .unwrap();
  assert_eq!(
    nested.tags,
    tags![
      ["e", "c".repeat(64), "", "root", "d".repeat(64)],
      ["e", parent.id, "", "reply", parent.pubkey],
      ["p", "d".repeat(64)],
      ["p", parent.pubkey],
      ["alt", "reply"]
    ]
  );
  assert!(
    NoteFactory::reply(&event(7), "invalid reply")
      .await
      .is_err()
  );
  assert!(NoteFactory::create("").reply_to(&event(7)).await.is_err());
  let mut malformed = event(1);
  malformed.pubkey = "alice".into();
  assert!(NoteFactory::reply(&malformed, "reply").await.is_err());
  assert!(
    NoteFactory::create("reply")
      .reply_to(&malformed)
      .await
      .is_ok()
  );
  let mut draft = EventTemplate::default();
  op::channel::include_channel_pointer_tag(&mut draft, &parent);
  assert_eq!(
    draft.tags,
    tags![["e", parent.id, "", "root", parent.pubkey]]
  );
  assert!(op::live_stream::include_live_stream_tag(&mut draft, &parent, None).is_err());
  let mut stream = event(30311);
  stream.tags = tags![["d", "show"]];
  op::live_stream::include_live_stream_tag(&mut draft, &stream, Some("wss://hint")).unwrap();
  assert_eq!(
    draft.tags[1],
    [
      "a",
      &format!("30311:{}:show", stream.pubkey),
      "wss://hint",
      "root"
    ]
  );
}

#[tokio::test]
async fn note_options_add_meta_mentions_and_replace_splits() {
  let key = "c".repeat(64);
  let options = NoteFactoryOptions {
    text: TextContentOptions {
      content_warning: Some("spoiler".into()),
      ..Default::default()
    },
    meta: MetaTagOptions {
      protected: Some(true),
      expiration: Some(100),
      alt: Some("note".into()),
    },
    zap: ZapOptions {
      splits: Some(vec![ZapSplit {
        pubkey: key.clone(),
        weight: 3,
        relay: None,
      }]),
    },
  };
  let text = format!("Hello #Rust nostr:{}", core::npub_encode(&key).unwrap());
  let note = NoteFactory::with_options(text, options)
    .subject("intro")
    .mention(key.clone())
    .add_hashtag("#RUST")
    .hashtags(vec!["Test".into()])
    .zap_split(ZapOptions::default())
    .await
    .unwrap();
  assert_eq!(
    note.tags,
    tags![
      ["p", key],
      ["t", "rust"],
      ["content-warning", "spoiler"],
      ["-"],
      ["expiration", "100"],
      ["alt", "note"],
      ["zap", key, "", "3"],
      ["subject", "intro"],
      ["t", "test"]
    ]
  );
  let mut modified = note;
  op::zap_split::set_zap_split_tags(&mut modified, &[]);
  assert!(!modified.tags.iter().any(|t| t[0] == "zap"));
}

#[tokio::test]
async fn chat_replies_and_forum_threads_keep_public_mentions_and_attachments() {
  let blank = ChatMessageFactory::create("").await.unwrap();
  assert_eq!(blank.kind, 9);
  assert!(blank.content.is_empty() && blank.tags.is_empty());
  let parent = event(9);
  let reference = format!("nostr:{}", core::npub_encode(&parent.pubkey).unwrap());
  let lightweight = ChatMessageFactory::create(format!("hey {reference}!"))
    .reply_to(EventPointer::from(&parent))
    .await
    .unwrap();
  assert_eq!(lightweight.content, format!("hey {reference}!"));
  assert_eq!(
    lightweight.tags,
    tags![["p", parent.pubkey], ["q", parent.id, "", parent.pubkey]]
  );
  let file = FileMetadataFields {
    url: Some("https://a.com/a.png".into()),
    mime_type: Some("image/png".into()),
    ..Default::default()
  };
  let chat = ChatMessageFactory::reply(&parent, "ok :apple:")
    .mention("alice")
    .attachments(vec![file])
    .emojis(vec![emoji()])
    .await
    .unwrap();
  assert_eq!(
    chat.tags,
    tags![
      ["q", parent.id, "", parent.pubkey],
      ["p", "alice"],
      ["imeta", "url https://a.com/a.png", "m image/png"],
      ["emoji", "apple", "https://cdn/a.png"]
    ]
  );
  let forum = ForumThreadFactory::create("topic", ":apple:")
    .mention("bob")
    .add_hashtag("#Rust")
    .hashtags(vec!["other".into()])
    .emojis(vec![emoji()])
    .await
    .unwrap();
  assert_eq!(forum.kind, 11);
  assert_eq!(forum.content, ":apple:");
  assert_eq!(
    forum.tags,
    tags![
      ["title", "topic"],
      ["p", "bob"],
      ["t", "rust"],
      ["t", "other"],
      ["emoji", "apple", "https://cdn/a.png"]
    ]
  );
  let title_only = ForumThreadFactory::create("GM", "").await.unwrap();
  assert!(title_only.content.is_empty());
  assert_eq!(title_only.tags, tags![["title", "GM"]]);
  let thread = from_draft(
    ForumThreadFactory::create("GM", format!("hi {reference} #nostr"))
      .await
      .unwrap(),
  );
  assert!(thread.tags.contains(&op::pair("p", &parent.pubkey)));
  assert!(thread.tags.contains(&op::pair("t", "nostr")));
  let comment = CommentFactory::create(&thread, "yes").await.unwrap();
  assert_eq!(comment.kind, 1111);
  assert!(comment.tags.contains(&op::pair("K", "11")));
  assert_eq!(comment.tags[0][1], thread.id);
}

#[tokio::test]
async fn comment_roots_survive_nesting_but_bare_comment_pointers_fail() {
  let root = event(9);
  let mut parent = from_draft(CommentFactory::create(&root, "reply").await.unwrap());
  let unsigned = gift_wrap::to_rumor(root.clone(), None).await.unwrap();
  let reply = CommentFactory::create(&unsigned, "reply").await.unwrap();
  assert_eq!(reply.tags, parent.tags);
  assert_eq!(parent.tags[0], ["E", &root.id, "", &root.pubkey]);
  parent.id = "c".repeat(64);
  let nested = CommentFactory::reply(&parent, "deep")
    .group(GroupPointer {
      id: "r".into(),
      relay: "site.org".into(),
      name: None,
    })
    .add_hashtag("Topic")
    .hashtags(vec!["b".into()])
    .await
    .unwrap();
  let unsigned_reply = gift_wrap::to_rumor(parent.clone(), None).await.unwrap();
  let nested_unsigned = CommentFactory::reply(&unsigned_reply, "deep")
    .await
    .unwrap();
  assert_eq!(nested_unsigned.tags, nested.tags[..6]);
  assert_eq!(nested.tags[0][1], root.id);
  assert_eq!(nested.tags[3][1], parent.id);
  assert_eq!(
    &nested.tags[6..],
    tags![["h", "r", "wss://site.org/"], ["t", "topic"], ["t", "b"]]
  );
  let ptr = EventPointer::from(&root);
  assert_eq!(
    CommentFactory::create(ptr, "body").await.unwrap().tags,
    parent.tags
  );
  let addr = CommentFactory::create(address(30023, "guide"), "nice")
    .await
    .unwrap();
  assert_eq!(addr.tags[0][0], "A");
  let bad = CommentPointer::Event(CommentEventPointer {
    kind: 1111,
    ..Default::default()
  });
  assert!(CommentFactory::create(bad, "no root").await.is_err());
  assert!(
    CommentFactory::create(address(1111, "x"), "bad")
      .await
      .is_err()
  );
  assert!(
    CommentFactory::create(EventPointer::from("unknown"), "missing kind")
      .await
      .is_err()
  );
  assert!(
    CommentFactory::create(&event(1111), "missing root")
      .await
      .is_err()
  );
}

#[tokio::test]
async fn legacy_message_round_trips_and_rejects_a_non_message_parent() {
  let sender = Arc::new(PrivateKeySigner::new());
  let receiver = PrivateKeySigner::new();
  let pk = receiver.public_key();
  let first = LegacyMessageFactory::create(&pk, "hello", vec![])
    .sign_with(sender.clone())
    .await
    .unwrap();
  assert_eq!(first.tags, tags![["p", pk]]);
  assert_eq!(
    receiver
      .nip04_decrypt(&first.pubkey, &first.content)
      .await
      .unwrap(),
    "hello"
  );
  let second = LegacyMessageFactory::reply(&first, &pk, ":apple:", vec![emoji()])
    .sign_with(sender.clone())
    .await
    .unwrap();
  assert_eq!(
    second.tags,
    tags![
      ["p", pk],
      ["emoji", "apple", "https://cdn/a.png"],
      ["e", first.id]
    ]
  );
  assert_eq!(
    receiver
      .nip04_decrypt(&first.pubkey, &second.content)
      .await
      .unwrap(),
    ":apple:"
  );
  assert!(
    LegacyMessageFactory::reply(&event(1), &pk, "test", vec![])
      .sign_with(sender)
      .await
      .is_err()
  );
}

#[tokio::test]
async fn wrapped_messages_never_promote_mentions_to_recipients() {
  let text = format!(
    "nostr:{} :apple:",
    core::npub_encode(&"c".repeat(64)).unwrap()
  );
  let options = TextContentOptions {
    emojis: vec![emoji()],
    content_warning: Some(true.into()),
  };
  let message = WrappedMessageFactory::reply("m", "alice", "before")
    .text(&text, options)
    .subject("chat")
    .await
    .unwrap();
  assert_eq!(message.content, text);
  assert_eq!(
    message.tags,
    tags![
      ["p", "alice"],
      ["e", "m"],
      ["emoji", "apple", "https://cdn/a.png"],
      ["content-warning"],
      ["subject", "chat"]
    ]
  );
  let mut draft = WrappedMessageFactory::create(vec!["a".to_owned(), "a".to_owned()], &text)
    .text(&text, TextContentOptions::default())
    .await
    .unwrap();
  op::wrapped_message::set_conversation(
    &mut draft,
    ["a".into(), "b".into(), "me".into()].as_slice(),
    "me",
  )
  .unwrap();
  assert_eq!(draft.tags, tags![["p", "a"], ["p", "b"]]);
  op::wrapped_message::set_conversation(&mut draft, "a:c:me:c", "me").unwrap();
  assert_eq!(draft.tags, tags![["p", "a"], ["p", "b"], ["p", "c"]]);
  let mut previous = event(14);
  previous.tags = tags![["p", "d"], ["p", "me"]];
  op::wrapped_message::set_conversation(&mut draft, &previous, "me").unwrap();
  assert_eq!(draft.tags[3..], tags![["p", previous.pubkey], ["p", "d"]]);
  assert!(op::wrapped_message::set_conversation(&mut draft, &event(1), "me").is_err());
  let rumor = gift_wrap::to_rumor(previous, None).await.unwrap();
  let reply = WrappedMessageFactory::reply(&rumor, "alice", "yes")
    .await
    .unwrap();
  assert_eq!(reply.tags, tags![["p", "alice"], ["e", rumor.id]]);
  assert!(
    WrappedMessageFactory::reply(&event(1), "alice", "no")
      .await
      .is_err()
  );
}

#[tokio::test]
async fn file_messages_require_a_url_and_use_nip17_encryption_fields() {
  assert!(
    FileMessageFactory::create("bob", FileMetadataFields::default())
      .await
      .is_err()
  );
  let file = FileMetadataFields {
    url: Some("https://files/a".into()),
    mime_type: Some("image/png".into()),
    encryption_algorithm: Some("aes-gcm".into()),
    decryption_key: Some("key".into()),
    decryption_nonce: Some("nonce".into()),
    sha256: Some("x".into()),
    original_sha256: Some("ox".into()),
    size: Some(32),
    dimensions: Some("2x4".into()),
    blurhash: Some("blur".into()),
    thumbnail: Some("thumb".into()),
    alt: Some("cat".into()),
    fallback: vec!["https://files/b".into()],
    ..Default::default()
  };
  let message = FileMessageFactory::create("bob", file.clone())
    .reply_to(&event(14))
    .subject("pictures")
    .await
    .unwrap();
  assert_eq!(message.content, "https://files/a");
  assert_eq!(
    crate::common::helpers::get_file_message_metadata(&from_draft(message.clone())),
    Some(file)
  );
  assert_eq!(
    message.tags,
    tags![
      ["file-type", "image/png"],
      ["encryption-algorithm", "aes-gcm"],
      ["decryption-key", "key"],
      ["decryption-nonce", "nonce"],
      ["x", "x"],
      ["ox", "ox"],
      ["size", "32"],
      ["dim", "2x4"],
      ["blurhash", "blur"],
      ["thumb", "thumb"],
      ["alt", "cat"],
      ["fallback", "https://files/b"],
      ["p", "bob"],
      ["e", "a".repeat(64)],
      ["subject", "pictures"]
    ]
  );
  let mut changed = message;
  op::file_message::set_file_message(
    &mut changed,
    &FileMetadataFields {
      url: Some("x".into()),
      alt: Some("".into()),
      ..Default::default()
    },
  )
  .unwrap();
  assert_eq!(changed.tags[0][0], "fallback");
}

#[tokio::test]
async fn gift_wrap_signs_two_distinct_layers_and_keeps_unsigned_payload_private() {
  let sender = PrivateKeySigner::new();
  let receiver = PrivateKeySigner::new();
  let pk = receiver.public_key();
  let draft = WrappedMessageFactory::create(pk.clone(), "secret")
    .await
    .unwrap();
  assert!(gift_wrap::to_rumor(draft.clone(), None).await.is_err());
  let stamped = UnsignedEvent {
    pubkey: sender.public_key(),
    template: draft.clone(),
  };
  let rumor = gift_wrap::to_rumor(stamped, None).await.unwrap();
  let from_event = gift_wrap::to_rumor(Event::from(rumor.clone()), None)
    .await
    .unwrap();
  assert_eq!(from_event.id, rumor.id);
  let gift = GiftWrapFactory::wrap_event(&sender, &pk, rumor.clone(), MetaTagOptions::default())
    .await
    .unwrap();
  assert_eq!(gift.kind, 1059);
  assert_ne!(gift.pubkey, sender.public_key());
  assert_ne!(gift.pubkey, pk);
  assert!(crate::signers::verify_event(&gift));
  assert_eq!(gift.tags, tags![["p", pk], ["alt", "A gift-wrapped event"]]);
  let plaintext = receiver
    .nip44_decrypt(&gift.pubkey, &gift.content)
    .await
    .unwrap();
  assert_eq!(core::get_encrypted_content(&gift), Some(plaintext.as_str()));
  let seal = serde_json::from_str::<Event>(&plaintext).unwrap();
  assert!(crate::signers::verify_event(&seal));
  assert_eq!(seal.kind, 13);
  assert_eq!(seal.pubkey, sender.public_key());
  for timestamp in [seal.created_at, gift.created_at] {
    assert!((core::unix_now().saturating_sub(3601)..=core::unix_now()).contains(&timestamp));
  }
  let raw = receiver
    .nip44_decrypt(&seal.pubkey, &seal.content)
    .await
    .unwrap();
  let data = serde_json::from_str::<serde_json::Value>(&raw).unwrap();
  assert!(data.get("sig").is_none());
  assert_eq!(data["id"], rumor.id);
  assert_eq!(data["content"], "secret");
  let cached_seal = core::get_cached_value::<core::CachedEvent>(&gift, core::SEAL_SYMBOL).unwrap();
  assert_eq!(core::get_encrypted_content(cached_seal), Some(raw.as_str()));
  let cached_rumor =
    core::get_cached_value::<core::CachedEvent>(cached_seal, core::RUMOR_SYMBOL).unwrap();
  assert_eq!(cached_rumor.content, "secret");
  assert_eq!(
    crate::common::helpers::get_rumor_seals(cached_rumor)[0].id,
    seal.id
  );
  assert_eq!(
    crate::common::helpers::get_rumor_gift_wraps(cached_rumor)[0].id,
    gift.id
  );
  assert_eq!(
    crate::common::helpers::get_seal_gift_wrap(cached_seal)
      .unwrap()
      .id,
    gift.id
  );
  let signed = GiftWrapFactory::create(
    &sender,
    &pk,
    draft,
    MetaTagOptions {
      alt: Some("DM".into()),
      ..Default::default()
    },
  )
  .await
  .unwrap();
  assert_ne!(gift.pubkey, signed.pubkey);
  assert_eq!(signed.tags[1], ["alt", "DM"]);
  let nested = GiftWrapFactory::create(
    &sender,
    &pk,
    WrappedMessageFactory::create(pk.clone(), "nested").subject("private"),
    MetaTagOptions::default(),
  )
  .await
  .unwrap();
  let nested_seal: Event = serde_json::from_str(
    &receiver
      .nip44_decrypt(&nested.pubkey, &nested.content)
      .await
      .unwrap(),
  )
  .unwrap();
  let nested_rumor: Rumor = serde_json::from_str(
    &receiver
      .nip44_decrypt(&nested_seal.pubkey, &nested_seal.content)
      .await
      .unwrap(),
  )
  .unwrap();
  assert_eq!(nested_rumor.template.content, "nested");
  assert_eq!(
    nested_rumor.template.tags,
    tags![["p", pk], ["subject", "private"]]
  );
  assert!(
    gift_wrap::seal_rumor(&rumor, "bad", Some(&sender))
      .await
      .is_err()
  );
  assert!(
    gift_wrap::wrap_seal(&seal, "bad", MetaTagOptions::default())
      .await
      .is_err()
  );
}
