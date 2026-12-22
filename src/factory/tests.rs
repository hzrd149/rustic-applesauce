use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};

use super::operations::{self as op, tag};
use super::*;
use crate::Event;
use crate::helpers::{self, AddressPointer, EventPointer, ProfilePointer};
use crate::signers::{PrivateKeySigner, ReadonlySigner, Signer, SignerError, verify_event};

mod typed;

fn event(kind: u64) -> Event {
  Event {
    id: "id".into(),
    pubkey: "alice".into(),
    kind,
    created_at: 1,
    tags: vec![],
    content: String::new(),
    sig: "sig".into(),
  }
}

fn signer() -> Arc<PrivateKeySigner> {
  Arc::new(PrivateKeySigner::from_bytes(&[1; 32]).unwrap())
}

fn pointer(kind: u64) -> AddressPointer {
  AddressPointer {
    kind,
    pubkey: "a".repeat(64),
    identifier: "identifier".into(),
    relays: vec!["http://unsafe".into(), "wss://RELAY.example.com".into()],
  }
}

#[tokio::test]
async fn templates_are_unsigned_and_replacements_advance_even_with_clock_skew() {
  let mut previous = event(10000);
  previous.created_at = helpers::unix_now() + 10;
  previous.tags = vec![vec!["p".into(), "e".into()]];
  let mut next = EventFactory::from_event(&previous).await.unwrap();
  assert_eq!(next.created_at, previous.created_at + 1);
  next.tags.clear();
  assert_eq!(previous.tags.len(), 1);
  previous.kind = 30000;
  assert_eq!(
    to_event_template(&previous).created_at,
    previous.created_at + 1
  );
  previous.created_at = u64::MAX;
  assert_eq!(to_event_template(&previous).created_at, u64::MAX);
  previous.kind = 1;
  assert!(to_event_template(&previous).created_at <= helpers::unix_now());
  previous.kind = 3;
  previous.created_at = 0;
  assert!(to_event_template(&previous).created_at > 1);
  let stripped = op::strip_signature(&previous);
  assert_eq!(stripped.pubkey, previous.pubkey);
  assert_eq!(op::strip_stamp(stripped).created_at, 0);
  assert!(
    EventFactory::from_kind(30000)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
  assert!(blank_event_template(29999).tags.is_empty());
  let mut template = blank_event_template(30000);
  assert_eq!(template.tags[0][0], "d");
  assert_eq!(template.tags[0][1].len(), 21);
  assert_ne!(template, blank_event_template(30000));
  let original = template.clone();
  op::include_replaceable_identifier(&mut template, Some("ignored"));
  assert_eq!(template, original);
  template.tags[0][1].clear();
  op::include_replaceable_identifier(&mut template, Some("chosen"));
  assert_eq!(template.tags, [["d", "chosen"]]);
  template.tags.clear();
  op::include_replaceable_identifier(&mut template, None);
  assert_eq!(template.tags[0][1].len(), 21);
  template.kind = 1;
  template.tags.clear();
  op::include_replaceable_identifier(&mut template, None);
  assert!(template.tags.is_empty());
  template.created_at = 0;
  op::update_created_at(&mut template);
  assert!(template.created_at > 0);
}

#[tokio::test]
async fn transformations_are_ordered_and_the_signer_is_available_to_earlier_steps() {
  let signer = signer();
  let original = EventFactory::from_kind(1)
    .content("hello")
    .transform_async(|draft, signer| {
      Box::pin(async move {
        draft
          .tags
          .push(vec!["p".into(), signer.unwrap().get_public_key().await?]);
        Ok(())
      })
    })
    .created(1234567890);
  let sibling = original.clone().with_signer(signer.clone());
  let stamped = original.clone().stamp().await.unwrap();
  assert_eq!(stamped.pubkey, signer.public_key());
  assert_eq!(stamped.template.created_at, 1234567890);
  assert_eq!(stamped.template.tags, [["p", &signer.public_key()]]);
  let mut flat = serde_json::to_value(&stamped).unwrap();
  assert_eq!(flat["content"], json!("hello"));
  assert!(flat.get("id").is_none());
  assert!(flat.get("sig").is_none());
  assert_eq!(
    serde_json::from_value::<UnsignedEvent>(flat.take()).unwrap(),
    stamped
  );
  let signed = sibling.sign().await.unwrap();
  assert!(verify_event(&signed));
  assert_eq!(signed.pubkey, stamped.pubkey);
  assert_eq!(signed.tags, stamped.template.tags);
  assert_eq!(signed.created_at, stamped.template.created_at);
  assert_eq!(signed.content, stamped.template.content);
  let stripped = EventFactory::from_kind(1)
    .content("public")
    .strip()
    .await
    .unwrap();
  assert_eq!(stripped.content, "public");
  let explicit = PrivateKeySigner::new();
  let key = explicit.public_key();
  assert_eq!(
    original.sign_with(Arc::new(explicit)).await.unwrap().pubkey,
    key
  );
}

#[tokio::test]
async fn client_hints_and_meta_tags_respect_privacy_and_singleton_order() {
  let address = pointer(30023);
  let draft = EventFactory::from_kind(1)
    .meta(MetaTagOptions {
      protected: Some(true),
      expiration: Some(5),
      alt: Some("old".into()),
    })
    .expiration(8)
    .alt("new")
    .client_tag("example", Some(address.clone()))
    .content_warning(true)
    .content_warning("sensitive")
    .await
    .unwrap();
  assert_eq!(
    json!(draft.tags),
    json!([
      ["-"],
      ["expiration", "8"],
      ["alt", "new"],
      [
        "client",
        "example",
        format!("31990:{}:identifier", "a".repeat(64)),
        "wss://relay.example.com/"
      ],
      ["content-warning", "sensitive"]
    ])
  );
  let mut next = EventFactory::new(draft)
    .content_warning(String::from("edited"))
    .content_warning(false)
    .protected(false)
    .meta(MetaTagOptions {
      protected: Some(false),
      expiration: Some(0),
      alt: Some(String::new()),
    })
    .await
    .unwrap();
  op::set_client(&mut next, "unused", None, false);
  assert_eq!(next.tags[2][1], "example");
  op::set_client(&mut next, "app", None, true);
  assert_eq!(
    next.tags,
    [["expiration", "8"], ["alt", "new"], ["client", "app"]]
  );
  let mut unsafe_hint = address;
  unsafe_hint.relays.pop();
  op::set_client(&mut next, "app", Some(&unsafe_hint), true);
  assert_eq!(next.tags[2].len(), 3);
  for kind in [4, 13, 14, 1059] {
    assert!(
      EventFactory::from_kind(kind)
        .client_tag("private", None)
        .await
        .unwrap()
        .tags
        .is_empty()
    );
  }
}

#[test]
fn tag_operations_distinguish_named_values_singletons_and_pointers() {
  let mut draft = EventTemplate::default();
  op::include_name_value_tag(&mut draft, vec!["b".into(), "1".into()], false);
  op::include_name_value_tag(&mut draft, vec!["b".into(), "2".into()], true);
  op::include_name_value_tag(&mut draft, vec!["b".into(), "1".into(), "x".into()], true);
  assert_eq!(json!(draft.tags), json!([["b", "1", "x"], ["b", "2"]]));
  tag::remove_name_value_tag(&mut draft.tags, "b", "1");
  assert_eq!(draft.tags, [["b", "2"]]);
  let mut tags = vec![Vec::new()];
  let user = ProfilePointer::from("pubkey");
  tag::add_profile_pointer_tag(&mut tags, &user, Some("hint"), true);
  tag::add_profile_pointer_tag(&mut tags, &user, None, false);
  tag::add_event_pointer_tag(&mut tags, &EventPointer::from("id"), Some("hint"), true);
  let address = pointer(30000);
  let coordinate = helpers::get_replaceable_address_from_pointer(&address);
  tag::add_address_pointer_tag(&mut tags, &address, Some("fallback"), true);
  assert_eq!(
    json!(tags),
    json!([
      [],
      ["p", "pubkey", "hint"],
      ["p", "pubkey"],
      ["e", "id", "hint"],
      ["a", coordinate, "http://unsafe"]
    ])
  );
  tag::remove_profile_pointer_tag(&mut tags, "pubkey");
  tag::remove_event_pointer_tag(&mut tags, "id");
  tag::remove_address_pointer_tag(&mut tags, &coordinate);
  assert_eq!(tags, [Vec::<String>::new()]);
  tag::add_relay_tag(&mut tags, "wss://RELAY.example:443/a//b", "relay", true).unwrap();
  tag::add_relay_tag(&mut tags, "wss://relay.example/a/b", "relay", true).unwrap();
  assert_eq!(tags[1], ["relay", "wss://relay.example/a/b"]);
  assert_eq!(tags.len(), 2);
  tag::remove_relay_tag(&mut tags, "broken", "relay");
  assert_eq!(tags.len(), 2);
  tag::remove_relay_tag(&mut tags, "wss://RELAY.example/a/b", "relay");
  assert_eq!(tags.len(), 1);
}

#[test]
fn text_content_repairs_mentions_merges_hints_and_ignores_url_fragments() {
  let pubkey = "a".repeat(64);
  let user = ProfilePointer {
    pubkey: pubkey.clone(),
    relays: vec!["wss://relay.example/".into()],
  };
  let note = EventPointer {
    id: "b".repeat(64),
    author: Some(pubkey.clone()),
    relays: user.relays.clone(),
    kind: Some(1),
  };
  let npub = helpers::npub_encode(&pubkey).unwrap();
  let nprofile = helpers::nprofile_encode(&user).unwrap();
  let encoded_note = helpers::note_encode(&note.id).unwrap();
  let nevent = helpers::nevent_encode(&note).unwrap();
  let address = pointer(30023);
  let naddr = helpers::naddr_encode(&address).unwrap();
  let text = format!(
    "@{npub} {nprofile} {encoded_note} {nevent} nostr:{naddr} #Nostr! #NOSTR https://example.org/v2#install [Details](#details) #日本語。 :ok: :cat: :missing:"
  );
  let mut draft = EventTemplate {
    tags: vec![vec!["p".into(), pubkey.clone(), String::new()]],
    ..Default::default()
  };
  op::set_short_text_content(
    &mut draft,
    &text,
    &TextContentOptions {
      emojis: vec![
        Emoji {
          shortcode: "ok".into(),
          url: "https://site/ok.png".into(),
          address: None,
        },
        Emoji {
          shortcode: "cat".into(),
          url: "https://site/cat.png".into(),
          address: Some(address),
        },
      ],
      content_warning: Some(ContentWarning::Enabled(true)),
    },
  );
  assert!(draft.content.starts_with(&format!(
    "nostr:{npub} nostr:{nprofile} nostr:{encoded_note} nostr:{nevent} nostr:{naddr} "
  )));
  assert_eq!(
    json!(draft.tags),
    json!([
      ["p", pubkey, "wss://relay.example/"],
      ["q", note.id, "wss://relay.example/", pubkey],
      ["t", "nostr"],
      ["t", "日本語"],
      ["emoji", "ok", "https://site/ok.png"],
      [
        "emoji",
        "cat",
        "https://site/cat.png",
        format!("30023:{pubkey}:identifier")
      ],
      ["content-warning"]
    ])
  );
  let copy = draft.clone();
  op::tag_pubkey_mentions(&mut draft);
  op::include_quote_tags(&mut draft);
  op::include_content_hashtags(&mut draft);
  assert_eq!(draft, copy);
  draft.tags.clear();
  op::set_short_text_content(&mut draft, format!("{npub} #hello."), &Default::default());
  assert_eq!(draft.tags, [["p", &pubkey], ["t", "hello"]]);
}

#[tokio::test]
async fn profile_fields_merge_and_invalid_profiles_fail_without_mutation() {
  let profile = ProfileFactory::create()
    .r#override(json!({"extra":42, "name":"old"}))
    .name("alice")
    .username("ali")
    .display_name("Alice")
    .about("hello")
    .picture("picture")
    .banner("banner")
    .website("site")
    .nip05("alice@example.org")
    .lnurlp("lnurl")
    .lightning_address("alice@wallet")
    .bot(false)
    .languages(vec!["en".into()])
    .sign_with(signer())
    .await
    .unwrap();
  let content = serde_json::from_str::<Value>(&profile.content).unwrap();
  assert_eq!(
    content,
    json!({
      "extra":42,"name":"alice","username":"ali","display_name":"Alice","about":"hello",
      "picture":"picture","banner":"banner","website":"site","nip05":"alice@example.org",
      "lud06":"lnurl","lud16":"alice@wallet","bot":false,"languages":["en"]
    })
  );
  let updated = ProfileFactory::modify(&profile)
    .unwrap()
    .update(json!({"extra":null}))
    .await
    .unwrap();
  let updated = serde_json::from_str::<Value>(&updated.content).unwrap();
  assert_eq!(updated["extra"], Value::Null);
  assert_eq!(updated["name"], "alice");
  assert!(ProfileFactory::modify(&event(0)).is_err());
  assert!(MailboxesFactory::modify(&profile).is_err());
  assert!(
    ProfileFactory::create()
      .r#override(json!([]))
      .await
      .is_err()
  );
  assert!(ProfileFactory::create().update(json!(1)).await.is_err());
  let repaired = ProfileFactory::create()
    .content("{")
    .name("a")
    .await
    .unwrap();
  assert_eq!(repaired.content, r#"{"name":"a"}"#);
}

#[tokio::test]
async fn deletes_include_unique_k_e_and_address_tags_in_input_order() {
  let first = event(1);
  let mut address = event(30001);
  address.id = "id2".into();
  address.tags.push(vec!["d".into(), "set".into()]);
  let delete = DeleteFactory::from_events([&first, &first])
    .events([
      DeleteTarget::from("id3"),
      address.into(),
      String::from("id3").into(),
    ])
    .reason("cleanup")
    .await
    .unwrap();
  assert_eq!(delete.kind, 5);
  assert_eq!(delete.content, "cleanup");
  assert_eq!(
    delete.tags,
    [
      ["k", "1"],
      ["e", "id"],
      ["e", "id3"],
      ["k", "30001"],
      ["e", "id2"],
      ["a", "30001:alice:set"]
    ]
  );
}

#[tokio::test]
async fn mailboxes_merge_remove_and_replace_only_the_requested_direction() {
  let relay = "wss://relay.example";
  let normalized = "wss://relay.example/";
  let signed = MailboxesFactory::create()
    .add_inbox(relay)
    .add_inbox(relay)
    .add_outbox(relay)
    .add_relay(relay)
    .sign_with(signer())
    .await
    .unwrap();
  assert_eq!(signed.kind, 10002);
  assert_eq!(signed.tags, [["r", normalized]]);
  assert!(verify_event(&signed));
  let both = MailboxesFactory::modify(&signed).unwrap();
  assert_eq!(
    both.clone().remove_inbox(relay).await.unwrap().tags,
    [["r", normalized, "write"]]
  );
  assert_eq!(
    both.clone().remove_outbox(relay).await.unwrap().tags,
    [["r", normalized, "read"]]
  );
  assert!(
    both
      .clone()
      .remove_relay(relay)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
  assert!(
    both
      .remove_inbox(relay)
      .remove_outbox(relay)
      .remove_inbox(relay)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
  let mixed = MailboxesFactory::with_options(MailboxesOptions {
    inboxes: Some(vec![relay.into(), "wss://read".into()]),
    outboxes: Some(vec![relay.into(), "wss://write".into()]),
  })
  .modify_public_tags(|tags| tags.push(vec!["other".into()]));
  let edited = mixed
    .clone()
    .inboxes(["wss://write", "wss://another"])
    .await
    .unwrap();
  assert_eq!(
    json!(edited.tags),
    json!([
      ["r", normalized, "write"],
      ["r", "wss://write/"],
      ["other"],
      ["r", "wss://another/", "read"]
    ])
  );
  let edited = mixed.outboxes(Vec::<String>::new()).await.unwrap();
  assert_eq!(
    json!(edited.tags),
    json!([
      ["r", normalized, "read"],
      ["r", "wss://read/", "read"],
      ["other"]
    ])
  );
  assert!(MailboxesFactory::modify(&event(10002)).is_err());
  assert!(ProfileFactory::modify(&signed).is_err());
  assert!(
    MailboxesFactory::with_options(Default::default())
      .inboxes(["broken"])
      .await
      .is_err()
  );
  assert!(MailboxesFactory::create().add_inbox("bad").await.is_err());
}

struct SpySigner {
  local: Arc<PrivateKeySigner>,
  known: bool,
  discoveries: AtomicUsize,
  decryptions: AtomicUsize,
  modified_kind: bool,
}

impl SpySigner {
  fn new(known: bool) -> Self {
    Self {
      local: signer(),
      known,
      discoveries: AtomicUsize::new(0),
      decryptions: AtomicUsize::new(0),
      modified_kind: false,
    }
  }
}

#[async_trait]
impl Signer for SpySigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.known.then(|| self.local.public_key())
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.discoveries.fetch_add(1, Ordering::SeqCst);
    self.local.get_public_key().await
  }

  async fn sign_event(&self, mut template: EventTemplate) -> Result<Event, SignerError> {
    if self.modified_kind {
      template.kind += 1;
    }
    self.local.sign_event(template).await
  }

  async fn nip04_decrypt(&self, pubkey: &str, content: &str) -> Result<String, SignerError> {
    self.decryptions.fetch_add(1, Ordering::SeqCst);
    self.local.nip04_decrypt(pubkey, content).await
  }

  async fn nip04_encrypt(&self, pubkey: &str, content: &str) -> Result<String, SignerError> {
    self.local.nip04_encrypt(pubkey, content).await
  }
}

#[tokio::test]
async fn signer_identity_is_discovered_only_when_needed_and_checked_on_return() {
  for known in [true, false] {
    let signer = SpySigner::new(known);
    let stamp = op::stamp(blank_event_template(1), &signer).await.unwrap();
    assert_eq!(stamp.pubkey, signer.local.public_key());
    assert_eq!(
      signer.discoveries.load(Ordering::SeqCst),
      usize::from(!known)
    );
    let other = PrivateKeySigner::new();
    assert_eq!(
      op::sign_unsigned(stamp, &other).await,
      Err(FactoryError::ModifiedAuthor)
    );
  }
  let mut signer = SpySigner::new(false);
  signer.modified_kind = true;
  assert_eq!(
    op::sign(blank_event_template(1), &signer).await,
    Err(FactoryError::ModifiedKind)
  );
  let factory = EventFactory::from_kind(1);
  assert_eq!(
    factory.clone().stamp().await,
    Err(FactoryError::MissingSigner)
  );
  assert_eq!(
    factory.clone().sign().await,
    Err(FactoryError::MissingSigner)
  );
  assert!(matches!(
    factory.sign_cached().await,
    Err(FactoryError::MissingSigner)
  ));
}

#[tokio::test]
async fn encrypted_content_is_retained_off_wire_and_discarded_on_replacement() {
  let sender = signer();
  let recipient = PrivateKeySigner::new();
  let secret = "demo plaintext for a specific recipient";
  let encrypted = EventFactory::from_kind(4)
    .encrypted_content(recipient.public_key(), secret, None)
    .alt("public")
    .with_signer(sender.clone());
  let cached = encrypted.clone().build_cached().await.unwrap();
  assert_eq!(cached.encrypted_content(), Some(secret));
  assert_eq!(
    recipient
      .nip04_decrypt(&sender.public_key(), &cached.template().content)
      .await
      .unwrap(),
    secret
  );
  assert_eq!(
    serde_json::to_value(&cached).unwrap(),
    json!(cached.template())
  );
  let signed = encrypted.clone().sign_cached().await.unwrap();
  assert!(verify_event(&signed));
  assert_eq!(helpers::get_encrypted_content(&signed), Some(secret));
  assert!(!serde_json::to_string(&signed).unwrap().contains(secret));
  assert!(!format!("{signed:?}").contains(secret));
  assert!(signed.has_tag_value("alt", "public"));
  for replaced in [
    encrypted.clone().content("changed"),
    encrypted.transform(|draft| draft.kind = 5),
  ] {
    assert!(
      replaced
        .build_cached()
        .await
        .unwrap()
        .encrypted_content()
        .is_none()
    );
  }
  let mut fresh = EventFactory::from_kind(1)
    .hidden_content(secret, Some(EncryptionMethod::Nip44))
    .with_signer(sender.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(
    sender
      .nip44_decrypt(&sender.public_key(), &fresh.template().content)
      .await
      .unwrap(),
    secret
  );
  fresh.cache_mut().set("test", 42);
  assert_eq!(fresh.cache().get::<i32>("test"), Some(&42));
  op::strip_symbols(&mut fresh);
  assert!(!fresh.cache().contains("test"));
  assert!(fresh.encrypted_content().is_none());
  let signed = EventFactory::from_cached(fresh)
    .with_signer(sender)
    .sign_cached()
    .await
    .unwrap();
  assert!(helpers::get_encrypted_content(&signed).is_none());
}

#[tokio::test]
async fn hidden_edits_decrypt_once_and_reuse_plaintext_across_public_edits() {
  let spy = Arc::new(SpySigner::new(true));
  let list = EventFactory::from_kind(10003)
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "one".into()]))
    .with_signer(spy.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(list.hidden_tags().unwrap(), [["e", "one"]]);
  assert!(!serde_json::to_string(&list).unwrap().contains("one"));
  let signed = EventFactory::new(list.into_template())
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "two".into()]))
    .alt("list")
    .try_modify_hidden_tags_with_public(|public, tags| {
      assert_eq!(*public, [["alt", "list"]]);
      tags.push(vec!["e".into(), "three".into()]);
      Ok(())
    })
    .with_signer(spy.clone())
    .sign_cached()
    .await
    .unwrap();
  assert!(verify_event(&signed));
  assert_eq!(spy.decryptions.load(Ordering::SeqCst), 1);
  assert_eq!(
    helpers::get_hidden_tags(&signed).unwrap(),
    [["e", "one"], ["e", "two"], ["e", "three"]]
  );
  let value = helpers::get_encrypted_content(&signed).unwrap();
  assert_eq!(value, r#"[["e","one"],["e","two"],["e","three"]]"#);
  assert_eq!(
    spy
      .nip04_decrypt(&signed.pubkey, &signed.content)
      .await
      .unwrap(),
    value
  );
}

#[tokio::test]
async fn tag_batches_are_atomic_and_accept_empty_or_mixed_edits() {
  let signer = signer();
  let mut draft = CachedTemplate::new(blank_event_template(10040));
  let original = draft.template().clone();
  op::modify_tags(&mut draft, &Default::default(), None)
    .await
    .unwrap();
  assert_eq!(draft.template(), &original);
  let options = ModifyTagsOptions {
    public: vec![Arc::new(|tags| {
      tags.push(vec!["p".into(), "public".into()]);
      Ok(())
    })],
    hidden: vec![Arc::new(|tags| {
      tags.push(vec!["p".into(), "private".into()]);
      Ok(())
    })],
  };
  assert_eq!(
    op::modify_tags(&mut draft, &options, None).await,
    Err(FactoryError::MissingSigner)
  );
  assert_eq!(draft.template(), &original);
  op::modify_tags(&mut draft, &options, Some(&*signer))
    .await
    .unwrap();
  assert_eq!(draft.template().tags, [["p", "public"]]);
  assert_eq!(draft.hidden_tags().unwrap(), [["p", "private"]]);
  let rebuilt = EventFactory::new(draft.into_template())
    .modify_tags(Default::default())
    .modify_tags(options)
    .with_signer(signer.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(rebuilt.template().tags, [["p", "public"], ["p", "public"]]);
  assert_eq!(
    rebuilt.hidden_tags().unwrap(),
    [["p", "private"], ["p", "private"]]
  );
  let mut copy = rebuilt.clone();
  let options = ModifyTagsOptions {
    public: vec![Arc::new(|tags| {
      tags.clear();
      Ok(())
    })],
    hidden: vec![Arc::new(|_| Err(FactoryError::Invalid("rejected")))],
  };
  assert!(
    op::modify_tags(&mut copy, &options, Some(&*signer))
      .await
      .is_err()
  );
  assert_eq!(copy.template(), rebuilt.template());
}

#[tokio::test]
async fn hidden_operations_report_unavailable_methods_and_invalid_payloads() {
  let signer = signer();
  assert_eq!(
    EventFactory::from_kind(1)
      .modify_hidden_tags(Vec::clear)
      .await,
    Err(FactoryError::MissingSigner)
  );
  assert_eq!(
    EventFactory::from_kind(1)
      .modify_hidden_tags(Vec::clear)
      .with_signer(signer.clone())
      .await,
    Err(FactoryError::UnsupportedHiddenTags(1))
  );
  assert_eq!(
    EventFactory::from_kind(1)
      .hidden_content("hello", None)
      .await,
    Err(FactoryError::MissingSigner)
  );
  assert_eq!(
    EventFactory::from_kind(1)
      .hidden_content("hello", None)
      .with_signer(signer.clone())
      .await,
    Err(FactoryError::UnsupportedEncryption(1))
  );
  let readonly = Arc::new(ReadonlySigner::new(&signer.public_key()).unwrap());
  assert_eq!(
    EventFactory::from_kind(4)
      .encrypted_content(signer.public_key(), "message", None)
      .with_signer(readonly)
      .await,
    Err(FactoryError::Signer(SignerError::Unsupported))
  );
  let invalid = EventFactory::from_kind(10003)
    .hidden_content("{", None)
    .with_signer(signer.clone());
  assert_eq!(
    invalid.clone().modify_hidden_tags(Vec::clear).await,
    Err(FactoryError::InvalidHiddenTags)
  );
  assert_eq!(
    EventFactory::new(invalid.await.unwrap())
      .modify_hidden_tags(Vec::clear)
      .with_signer(signer)
      .await,
    Err(FactoryError::InvalidHiddenTags)
  );
}

struct Offline;

#[async_trait]
impl Signer for Offline {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Err(SignerError::Unavailable)
  }
}

#[tokio::test]
async fn failed_async_steps_and_signers_do_not_publish_or_return_partial_results() {
  let factory = EventFactory::from_kind(1)
    .with_signer(Arc::new(Offline))
    .transform_async(|_, signer| {
      Box::pin(async move {
        signer.unwrap().get_public_key().await?;
        Ok(())
      })
    });
  let unavailable = FactoryError::Signer(SignerError::Unavailable);
  assert_eq!(factory.clone().stamp().await, Err(unavailable.clone()));
  assert_eq!(factory.clone().sign().await, Err(unavailable.clone()));
  assert_eq!(factory.sign_cached().await.err(), Some(unavailable.clone()));
  let offline = EventFactory::from_kind(10003).with_signer(Arc::new(Offline));
  assert_eq!(
    offline.clone().stamp_cached().await.err(),
    Some(unavailable.clone())
  );
  assert_eq!(
    offline.clone().hidden_content("message", None).await,
    Err(unavailable.clone())
  );
  assert_eq!(
    offline.clone().modify_hidden_tags(Vec::clear).await,
    Err(unavailable.clone())
  );
  assert_eq!(offline.sign().await, Err(unavailable));
  let readonly = Arc::new(ReadonlySigner::new(&signer().public_key()).unwrap());
  let unable = EventFactory::from_kind(10003).with_signer(readonly);
  assert_eq!(
    unable.clone().sign_cached().await.err(),
    Some(FactoryError::Signer(SignerError::Unsupported))
  );
  assert_eq!(
    unable
      .hidden_content("x", Some(EncryptionMethod::Nip44))
      .await,
    Err(FactoryError::Signer(SignerError::Unsupported))
  );
  for kind in [10003, 10040] {
    assert_eq!(
      EventFactory::from_kind(kind)
        .content("bad")
        .with_signer(signer())
        .modify_hidden_tags(Vec::clear)
        .await,
      Err(FactoryError::Signer(SignerError::Decryption))
    );
  }
  let mut draft = CachedTemplate::new(blank_event_template(1));
  let invalid = FactoryError::Invalid("public edit failed");
  let opts = ModifyTagsOptions {
    public: vec![Arc::new(|_| {
      Err(FactoryError::Invalid("public edit failed"))
    })],
    hidden: vec![],
  };
  assert_eq!(op::modify_tags(&mut draft, &opts, None).await, Err(invalid));
}

#[test]
fn invalid_mailbox_input_keeps_the_entire_previous_list_intact() {
  let original = EventTemplate {
    kind: 10002,
    tags: vec![vec!["r".into(), "wss://valid/".into()]],
    ..Default::default()
  };
  let mut draft = original.clone();
  for error in [
    op::add_outbox_relay(&mut draft, "bad"),
    op::add_mailbox_relay(&mut draft, "bad"),
    op::remove_inbox_relay(&mut draft, "bad"),
    op::remove_outbox_relay(&mut draft, "bad"),
    op::set_outbox_relays(&mut draft, &["wss://valid".into(), "bad".into()]),
  ] {
    assert!(matches!(error, Err(FactoryError::InvalidUrl(_))));
  }
  assert_eq!(draft, original);
}

#[tokio::test]
async fn rejected_transformations_cannot_expose_an_intermediate_draft() {
  let signer = signer();
  let reject = EventFactory::from_kind(10003).try_transform(|draft| {
    draft.tags.push(vec!["e".into(), "incomplete".into()]);
    Err(FactoryError::Invalid("rejected"))
  });
  assert_eq!(
    reject.sign_with(signer.clone()).await,
    Err(FactoryError::Invalid("rejected"))
  );
  let reject = EventFactory::from_kind(10003).try_modify_hidden_tags(|tags| {
    tags.push(vec!["e".into(), "incomplete".into()]);
    Err(FactoryError::Invalid("private edit rejected"))
  });
  assert_eq!(
    reject.sign_with(signer).await,
    Err(FactoryError::Invalid("private edit rejected"))
  );
}

#[tokio::test]
async fn only_preserved_metadata_reaches_a_signed_event() {
  let mut draft = CachedTemplate::new(blank_event_template(1));
  assert!(draft.cache().is_empty());
  draft
    .cache_mut()
    .set(helpers::RUMOR_SYMBOL, "private rumor");
  draft.cache_mut().set("internal", "ordinary");
  let signed = EventFactory::from_cached(draft)
    .alt("public")
    .with_signer(signer())
    .sign_cached()
    .await
    .unwrap();
  assert_eq!(
    signed.cache().get::<&str>(helpers::RUMOR_SYMBOL),
    Some(&"private rumor")
  );
  assert!(!signed.cache().contains("internal"));
  assert!(
    !serde_json::to_string(&signed)
      .unwrap()
      .contains("private rumor")
  );
}

#[tokio::test]
async fn cached_templates_carry_only_plaintext_for_the_same_kind_and_ciphertext() {
  let signer = signer();
  let original = EventFactory::from_kind(10003)
    .hidden_content("[[\"t\",\"rust\"]]", None)
    .sign_cached_with(signer.clone())
    .await
    .unwrap();
  let updated = EventFactory::from_event(&original)
    .inherit_content_cache(&original)
    .erase_marker()
    .alt("new")
    .sign_cached_with(signer.clone())
    .await
    .unwrap();
  assert_eq!(updated.content, original.content);
  assert_eq!(
    helpers::get_encrypted_content(&updated),
    Some("[[\"t\",\"rust\"]]")
  );
  for (kind, content) in [(1, original.content.clone()), (10003, "other".into())] {
    assert!(
      EventFactory::new(EventTemplate {
        kind,
        content,
        ..Default::default()
      })
      .inherit_content_cache(&original)
      .build_cached()
      .await
      .unwrap()
      .encrypted_content()
      .is_none()
    );
  }
}

#[tokio::test]
async fn expiration_claim_names_can_be_overridden_without_affecting_sibling_factories() {
  let factory = EventFactory::from_kind(27519);
  let token = factory.clone().with_expiration_tag("exp");
  assert_eq!(
    token
      .clone()
      .expiration(5)
      .expiration(10)
      .await
      .unwrap()
      .tags,
    [["exp", "10"]]
  );
  assert!(
    token
      .expiration(Some(5))
      .expiration(None)
      .await
      .unwrap()
      .tags
      .is_empty()
  );
  assert_eq!(
    factory.expiration(5).await.unwrap().tags,
    [["expiration", "5"]]
  );
}

#[tokio::test]
async fn relay_hint_callbacks_only_resolve_missing_hints_and_leave_failed_edits_untouched() {
  async fn relay(key: &str) -> Result<Option<String>, FactoryError> {
    match key {
      "alice" | "note" => Ok(Some(format!("wss://{key}.test/"))),
      "none" => Ok(None),
      _ => Err(FactoryError::Invalid("unknown key")),
    }
  }

  let mut tags = vec![
    vec!["t".to_owned(), "kept".to_owned()],
    vec!["p".into(), "alice".into(), "old".into()],
  ];
  let alice = ProfilePointer::from("alice");
  tag::add_profile_pointer_tag_with(&mut tags, &alice, relay, true)
    .await
    .unwrap();
  assert_eq!(
    tags,
    [
      ["t".to_string(), "kept".into()].to_vec(),
      vec!["p".into(), "alice".into(), "wss://alice.test/".into()]
    ]
  );
  let mut note = EventPointer::from("note");
  tag::add_event_pointer_tag_with(&mut tags, &note, relay, true)
    .await
    .unwrap();
  assert_eq!(tags[2], ["e", "note", "wss://note.test/"]);
  note.id = "unknown".into();
  note.relays = vec!["direct".into()];
  tag::add_event_pointer_tag_with(&mut tags, &note, relay, false)
    .await
    .unwrap();
  assert_eq!(tags[3], ["e", "unknown", "direct"]);
  let mut address = pointer(30023);
  let name = helpers::get_replaceable_address_from_pointer(&address);
  tag::add_address_pointer_tag_with(&mut tags, &address, relay, true)
    .await
    .unwrap();
  assert_eq!(tags[4], ["a", &name, "http://unsafe"]);
  address.relays.clear();
  let before = tags.clone();
  assert_eq!(
    tag::add_address_pointer_tag_with(&mut tags, &address, relay, true).await,
    Err(FactoryError::Invalid("unknown key"))
  );
  assert_eq!(tags, before);
  address.pubkey = "alice".into();
  tag::add_address_pointer_tag_with(&mut tags, &address, relay, true)
    .await
    .unwrap();
  assert_eq!(
    tags[5],
    ["a", "30023:alice:identifier", "wss://alice.test/"]
  );
  let missing = ProfilePointer::from("none");
  tag::add_profile_pointer_tag_with(&mut tags, &missing, relay, true)
    .await
    .unwrap();
  assert_eq!(tags[6], ["p", "none"]);
}

#[tokio::test]
async fn nullable_alt_tags_can_be_updated_or_cleared() {
  let label = "label".to_owned();
  let factory = EventFactory::from_kind(1063).alt(label.clone()).alt(&label);
  assert_eq!(
    factory.clone().alt(Some("updated")).await.unwrap().tags,
    [["alt", "updated"]]
  );
  assert!(factory.alt(None).await.unwrap().tags.is_empty());
}

#[tokio::test]
async fn pinned_typescript_templates_match_mailbox_transitions_text_and_signed_ids() {
  let vectors: Value = serde_json::from_str(include_str!("tests/upstream.json")).unwrap();
  let relay = "wss://a.test/";
  let other = "wss://b.test/";
  let cases = vectors["mailbox"].as_array().unwrap();
  assert_eq!(cases.len(), 8);
  for case in cases {
    let mut previous = event(10002);
    previous.pubkey = "a".repeat(64);
    previous.tags = serde_json::from_value(case["tags"].clone()).unwrap();
    let mailbox = MailboxesFactory::modify(&previous).unwrap();
    let operations = [
      mailbox.clone().add_inbox(relay),
      mailbox.clone().remove_inbox(relay),
      mailbox.clone().add_outbox(relay),
      mailbox.clone().remove_outbox(relay),
      mailbox.clone().add_relay(relay),
      mailbox.clone().remove_relay(relay),
      mailbox.clone().inboxes([relay, other, relay]),
      mailbox.outboxes([relay, other, relay]),
    ];
    for (index, factory) in operations.into_iter().enumerate() {
      let tags = factory.await.unwrap().tags;
      assert_eq!(
        json!(tags),
        case["expected"][index],
        "input {:?}, operation {index}",
        previous.tags
      );
    }
  }
  let options = TextContentOptions {
    emojis: vec![Emoji {
      shortcode: "wave".into(),
      url: "https://example.com/wave.png".into(),
      address: None,
    }],
    content_warning: Some(ContentWarning::from("spoilers")),
  };
  let text = vectors["text"].as_array().unwrap();
  assert_eq!(text.len(), 5);
  for case in text {
    let mut draft = blank_event_template(1);
    op::set_short_text_content(&mut draft, case["input"].as_str().unwrap(), &options);
    assert_eq!(draft.content, case["content"]);
    assert_eq!(json!(draft.tags), case["tags"]);
  }
  let profile = ProfileFactory::create()
    .name("alice")
    .about("building things")
    .bot(false)
    .languages(vec!["en".into(), "es".into()])
    .update(json!({"display_name":"Alice"}))
    .await
    .unwrap();
  assert_eq!(profile.content, vectors["profile"]);
  let id = "c".repeat(64);
  let mut article = event(30023);
  article.pubkey = "a".repeat(64);
  article.id = "d".repeat(64);
  article.tags.push(vec!["d".into(), "essay".into()]);
  let deleted =
    DeleteFactory::from_events([DeleteTarget::from(id.clone()), article.into(), id.into()])
      .reason("duplicate")
      .await
      .unwrap();
  assert_eq!(json!(deleted.tags), vectors["deleted"]);
  let signed = EventFactory::from_kind(1)
    .content("hello")
    .created(1700000000)
    .alt("hello")
    .protected(true)
    .expiration(1700000042)
    .sign_with(signer())
    .await
    .unwrap();
  assert_eq!(signed.id, vectors["id"]);
}

#[tokio::test]
async fn factory_services_run_async_tag_pipelines_and_keep_private_hints_off_the_wire() {
  let signer = signer();
  let services = EventFactoryServices {
    signer: Some(signer.clone()),
    client: Some(EventFactoryClient {
      name: "reader".into(),
      address: Some(ClientAddress {
        pubkey: signer.public_key(),
        identifier: "rust".into(),
      }),
    }),
    emojis: vec![Emoji {
      shortcode: "wave".into(),
      url: "https://site.test/wave.png".into(),
      address: None,
    }],
    relay_hints: RelayHintContext {
      get_event_relay_hint: Some(Arc::new(|id| {
        Box::pin(async move { Ok(Some(format!("wss://{id}.test/"))) })
      })),
      get_pubkey_relay_hint: Some(Arc::new(|pubkey| {
        Box::pin(async move {
          tokio::task::yield_now().await;
          Ok(Some(format!("wss://{pubkey}.test/")))
        })
      })),
    },
  };
  let context = &services.relay_hints;
  assert_eq!(
    services
      .get_event_relay_hint("note")
      .await
      .unwrap()
      .as_deref(),
    Some("wss://note.test/")
  );
  assert_eq!(
    services
      .get_pubkey_relay_hint("alice")
      .await
      .unwrap()
      .as_deref(),
    Some("wss://alice.test/")
  );
  let public = context.profile_pointer("alice", true);
  let private = helpers::tag_pipe(vec![
    Some(context.event_pointer("note", true)),
    None,
    Some(context.address_pointer(
      AddressPointer {
        pubkey: "bob".into(),
        identifier: "reference".into(),
        kind: 30023,
        relays: vec![],
      },
      true,
    )),
  ]);
  let event = services
    .configure(EventFactory::from_kind(10003))
    .modify_public_tags_async(public)
    .modify_hidden_tags_async(private)
    .sign_cached()
    .await
    .unwrap();
  assert_eq!(
    event.tags[0],
    [
      "client",
      "reader",
      &format!("31990:{}:rust", signer.public_key())
    ]
  );
  assert_eq!(event.tags[1], ["p", "alice", "wss://alice.test/"]);
  assert_eq!(
    helpers::get_hidden_tags(&event).unwrap(),
    [
      ["e", "note", "wss://note.test/"],
      ["a", "30023:bob:reference", "wss://bob.test/"],
    ]
  );
  assert!(
    !serde_json::to_string(&event)
      .unwrap()
      .contains("wss://bob.test/")
  );
  let mut draft = blank_event_template(1);
  op::set_short_text_content(&mut draft, ":wave:", &services.text_options(None));
  assert_eq!(
    draft.tags,
    [["emoji", "wave", "https://site.test/wave.png"]]
  );
  let empty = EventFactoryServices::default();
  assert_eq!(empty.get_event_relay_hint("note").await.unwrap(), None);
  assert_eq!(empty.get_pubkey_relay_hint("alice").await.unwrap(), None);
  let draft = empty
    .configure(EventFactory::from_kind(1))
    .modify_public_tags_async(empty.relay_hints.event_pointer("note", false))
    .await
    .unwrap();
  assert_eq!(draft.tags, [["e", "note"]]);
}

#[tokio::test]
async fn failed_relay_hints_abort_public_and_private_tag_changes_without_mutating_the_draft() {
  let failed: Operation<String, Option<String>> =
    Arc::new(|_| Box::pin(async { Err(FactoryError::Invalid("failed hint")) }));
  let context = RelayHintContext {
    get_event_relay_hint: Some(failed.clone()),
    get_pubkey_relay_hint: Some(failed),
  };
  let key = signer();
  let mut address = pointer(30023);
  address.relays.clear();
  let original = EventFactory::from_kind(10003)
    .with_signer(key.clone())
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "original".into()]))
    .build_cached()
    .await
    .unwrap();
  for operation in [
    context.profile_pointer("alice", false),
    context.event_pointer("note", true),
    context.address_pointer(address, true),
  ] {
    let mut draft = original.clone();
    assert_eq!(
      op::modify_hidden_tags_async(&mut draft, &*key, operation.clone()).await,
      Err(FactoryError::Invalid("failed hint"))
    );
    assert_eq!(draft.template(), original.template());
    assert_eq!(draft.hidden_tags().unwrap(), [["e", "original"]]);
    let public = EventFactory::from_kind(1).modify_public_tags_async(operation.clone());
    assert_eq!(public.await, Err(FactoryError::Invalid("failed hint")));
    let private = EventFactory::from_kind(10003).modify_hidden_tags_async(operation.clone());
    assert_eq!(private.clone().await, Err(FactoryError::MissingSigner));
    assert_eq!(
      private.with_signer(key.clone()).await,
      Err(FactoryError::Invalid("failed hint"))
    );
    assert_eq!(
      EventFactory::from_kind(1)
        .with_signer(key.clone())
        .modify_hidden_tags_async(operation)
        .await,
      Err(FactoryError::UnsupportedHiddenTags(1))
    );
  }
}

#[tokio::test]
async fn stripping_separates_signing_accounts_and_erases_prior_plaintext() {
  let alice = signer();
  let bob = Arc::new(PrivateKeySigner::new());
  let earlier = EventFactory::from_kind(10003)
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "private".into()]));
  let stripped = earlier.clone().strip();
  assert_eq!(
    stripped.clone().sign().await,
    Err(FactoryError::MissingSigner)
  );
  assert_eq!(
    stripped.clone().sign_with(bob.clone()).await,
    Err(FactoryError::MissingSigner)
  );
  let signed = earlier.with_signer(alice.clone()).sign().await.unwrap();
  assert_eq!(signed.pubkey, alice.public_key());
  let stripped = stripped
    .with_signer(bob.clone())
    .sign_cached()
    .await
    .unwrap();
  assert_eq!(stripped.pubkey, bob.public_key());
  assert!(helpers::get_encrypted_content(&stripped).is_none());
  let decrypted = alice
    .nip04_decrypt(&alice.public_key(), &stripped.content)
    .await
    .unwrap();
  assert_eq!(decrypted, r#"[["e","private"]]"#);
}

#[tokio::test]
async fn stamping_retains_private_tags_without_serializing_them_or_allowing_author_changes() {
  let alice = signer();
  let draft = EventFactory::from_kind(10003)
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "private".into()]));
  assert!(matches!(
    draft.clone().stamp_cached().await,
    Err(FactoryError::MissingSigner)
  ));
  let stamped = draft
    .with_signer(alice.clone())
    .stamp_cached()
    .await
    .unwrap();
  assert_eq!(stamped.pubkey(), alice.public_key());
  assert_eq!(stamped.draft().hidden_tags().unwrap(), [["e", "private"]]);
  let wire = serde_json::to_string(&stamped).unwrap();
  assert!(!wire.contains("private"));
  assert_eq!(
    serde_json::from_str::<UnsignedEvent>(&wire).unwrap(),
    stamped.clone().into_unsigned()
  );
  assert!(matches!(
    stamped.clone().sign(&PrivateKeySigner::new()).await,
    Err(FactoryError::ModifiedAuthor)
  ));
  let signed = stamped.sign(&*alice).await.unwrap();
  assert_eq!(
    helpers::get_hidden_tags(&signed).unwrap(),
    [["e", "private"]]
  );
}

#[tokio::test]
async fn per_factory_encryption_settings_keep_custom_kinds_scoped_and_survive_signing() {
  let signer = signer();
  let mut registry = helpers::EncryptionRegistry::default();
  let direct = registry.set_encrypted_content_encryption_method(50004, EncryptionMethod::Nip04);
  let private_list = registry.set_hidden_tags_encryption_method(50044, EncryptionMethod::Nip44);
  let registry = Arc::new(registry);
  let ordinary = EventFactory::from_kind(direct)
    .encrypted_content(signer.public_key(), "[]", None)
    .with_signer(signer.clone());
  assert_eq!(
    ordinary.clone().await,
    Err(FactoryError::UnsupportedEncryption(direct))
  );
  let custom = ordinary
    .with_encryption_registry(registry.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(custom.encrypted_content(), Some("[]"));
  assert_eq!(custom.hidden_tags(), None);
  assert_eq!(
    signer
      .nip04_decrypt(&signer.public_key(), &custom.template().content)
      .await
      .unwrap(),
    "[]"
  );

  let add = EventFactory::from_kind(private_list)
    .modify_hidden_tags(|tags| tags.push(vec!["p".into(), "secret".into()]));
  assert_eq!(
    add.clone().with_signer(signer.clone()).await,
    Err(FactoryError::UnsupportedHiddenTags(private_list))
  );
  let encrypted = add
    .with_encryption_registry(registry.clone())
    .sign_cached()
    .await
    .unwrap();
  assert_eq!(
    helpers::get_hidden_tags(&encrypted).unwrap(),
    [["p", "secret"]]
  );
  assert_eq!(
    signer
      .nip44_decrypt(&signer.public_key(), &encrypted.content)
      .await
      .unwrap(),
    r#"[["p","secret"]]"#
  );
  let modified = EventFactory::from_event(&encrypted)
    .with_encryption_registry(registry)
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "two".into()]))
    .sign_cached_with(signer)
    .await
    .unwrap();
  assert_eq!(
    helpers::get_hidden_tags(&modified).unwrap(),
    [["p", "secret"], ["e", "two"]]
  );
  assert!(!serde_json::to_string(&modified).unwrap().contains("secret"));
}

#[test]
fn existing_mention_tags_keep_only_the_first_supported_hints() {
  let pubkey = "a".repeat(64);
  let id = "b".repeat(64);
  let mut draft = blank_event_template(1);
  draft.tags = vec![
    vec![
      "p".into(),
      pubkey.clone(),
      "first".into(),
      "obsolete".into(),
    ],
    vec!["p".into(), pubkey.clone(), "second".into()],
    vec![
      "q".into(),
      id.clone(),
      String::new(),
      pubkey.clone(),
      "obsolete".into(),
    ],
    vec!["t".into(), "one".into(), "obsolete".into()],
  ];
  let npub = helpers::npub_encode(&pubkey).unwrap();
  let note = helpers::note_encode(&id).unwrap();
  op::set_short_text_content(
    &mut draft,
    format!("{npub} {note} #ONE"),
    &Default::default(),
  );
  assert_eq!(draft.tags[0], ["p", &pubkey, "first"]);
  assert_eq!(draft.tags[1], ["p", &pubkey, "second"]);
  assert_eq!(draft.tags[2], ["q", &id, "", &pubkey]);
  assert_eq!(draft.tags[3], ["t", "one"]);
}

#[test]
fn pointer_replacement_removes_only_matching_entries_and_keeps_duplicates_on_append() {
  let mut tags = vec![
    vec!["p".into(), "alice".into()],
    vec!["e".into(), "note".into(), "old".into()],
    vec!["e".into(), "note".into(), "duplicate".into()],
  ];
  let note = EventPointer::from("note");
  tag::add_event_pointer_tag(&mut tags, &note, Some("new"), true);
  assert_eq!(tags[0], ["p", "alice"]);
  assert_eq!(tags[1], ["e", "note", "new"]);
  tag::add_event_pointer_tag(&mut tags, &note, None, false);
  assert_eq!(tags[2], ["e", "note"]);
  let mut address = pointer(30023);
  address.relays.clear();
  let coordinate = helpers::get_replaceable_address_from_pointer(&address);
  tag::add_address_pointer_tag(&mut tags, &address, Some("old"), true);
  tag::add_address_pointer_tag(&mut tags, &address, Some("new"), true);
  assert_eq!(tags[3], ["a", &coordinate, "new"]);
  tag::add_address_pointer_tag(&mut tags, &address, None, false);
  assert_eq!(tags[4], ["a", &coordinate]);
  let original = tags.clone();
  tag::remove_address_pointer_tag(&mut tags, "");
  tag::remove_address_pointer_tag(&mut tags, "invalid-address");
  assert_eq!(tags, original);
  tag::remove_address_pointer_tag(&mut tags, &coordinate);
  assert_eq!(tags, &original[..3]);
  tag::remove_event_pointer_tag(&mut tags, "note");
  assert_eq!(tags, [["p", "alice"]]);
}

#[test]
fn emoji_json_preserves_pack_addresses_and_omits_absent_fields() {
  let basic = json!({"shortcode":"wave","url":"https://example.com/wave.png"});
  let mut emoji: Emoji = serde_json::from_value(basic.clone()).unwrap();
  assert_eq!(emoji.address, None);
  assert_eq!(serde_json::to_value(&emoji).unwrap(), basic);
  emoji.address = Some(pointer(30030));
  let packed = serde_json::to_value(&emoji).unwrap();
  assert_eq!(packed["address"]["kind"], 30030);
  assert_eq!(serde_json::from_value::<Emoji>(packed).unwrap(), emoji);
}

#[tokio::test]
async fn hidden_tag_batches_skip_empty_edits_and_retain_order_on_addressable_lists() {
  let signer = signer();
  let original = EventTemplate {
    tags: vec![vec!["p".into(), "pubkey".into()]],
    content: "original content".into(),
    ..blank_event_template(10003)
  };
  let mut untouched = CachedTemplate::new(original.clone());
  op::modify_tags(
    &mut untouched,
    &ModifyTagsOptions::default(),
    Some(&*signer),
  )
  .await
  .unwrap();
  assert_eq!(untouched.template(), &original);
  assert_eq!(untouched.encrypted_content(), None);

  let list = EventFactory::from_kind(30000)
    .with_signer(signer)
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "test-id".into()]));
  let first = list.clone().build_cached().await.unwrap();
  assert_eq!(first.encrypted_content(), Some(r#"[["e","test-id"]]"#));
  assert_eq!(first.hidden_tags().unwrap(), [["e", "test-id"]]);
  let second = list
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "second-id".into()]))
    .build_cached()
    .await
    .unwrap();
  assert_eq!(
    second.hidden_tags().unwrap(),
    [["e", "test-id"], ["e", "second-id"]]
  );
}

#[tokio::test]
async fn explicit_hidden_tag_caches_survive_stamp_and_prevent_redundant_decryption() {
  let signer = Arc::new(SpySigner::new(true));
  let pubkey = signer.local.public_key();
  let ciphertext = signer
    .nip04_encrypt(&pubkey, r#"[["e","stale"]]"#)
    .await
    .unwrap();
  let mut draft = CachedTemplate::new(EventTemplate {
    content: ciphertext,
    ..blank_event_template(10003)
  });
  let tags: Tags = vec![vec!["e".into(), "cached".into()]];
  draft
    .cache_mut()
    .set(helpers::HIDDEN_TAGS_SYMBOL, zeroize::Zeroizing::new(tags));
  let stamped = op::stamp_cached(draft.clone(), &*signer).await.unwrap();
  assert_eq!(stamped.pubkey(), pubkey);
  assert_eq!(stamped.draft().hidden_tags().unwrap(), [["e", "cached"]]);
  assert!(!serde_json::to_string(&stamped).unwrap().contains("cached"));
  let edited = EventFactory::from_cached(draft.clone())
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "edited".into()]))
    .with_signer(signer.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(
    edited.hidden_tags().unwrap(),
    [["e", "cached"], ["e", "edited"]]
  );
  assert_eq!(draft.hidden_tags().unwrap(), [["e", "cached"]]);
  assert_eq!(signer.decryptions.load(Ordering::SeqCst), 0);
  let rebuilt = EventFactory::new(draft.into_template())
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "edited".into()]))
    .with_signer(signer.clone())
    .build_cached()
    .await
    .unwrap();
  assert_eq!(
    rebuilt.hidden_tags().unwrap(),
    [["e", "stale"], ["e", "edited"]]
  );
  assert_eq!(signer.decryptions.load(Ordering::SeqCst), 1);
  let mut no_content = CachedTemplate::new(blank_event_template(10003));
  no_content.cache_mut().set(
    helpers::ENCRYPTED_CONTENT_SYMBOL,
    zeroize::Zeroizing::new(r#"[["e","old-id"]]"#.to_owned()),
  );
  let changed = EventFactory::from_cached(no_content.clone())
    .modify_hidden_tags(|tags| tags.push(vec!["e".into(), "new-id".into()]))
    .with_signer(signer)
    .build_cached()
    .await
    .unwrap();
  assert_eq!(changed.hidden_tags().unwrap(), [["e", "new-id"]]);
  assert_eq!(no_content.hidden_tags().unwrap(), [["e", "old-id"]]);
}

#[tokio::test]
async fn alternating_mailbox_bulk_edits_keep_the_other_direction_intact() {
  let configured = MailboxesFactory::create()
    .add_relay("wss://both.test")
    .add_inbox("wss://in.test")
    .add_outbox("wss://out.test");
  let cleared = configured
    .clone()
    .inboxes(Vec::<String>::new())
    .await
    .unwrap();
  assert_eq!(
    cleared.tags,
    [
      ["r", "wss://both.test/", "write"],
      ["r", "wss://out.test/", "write"]
    ]
  );
  let inbox = configured.inboxes(["wss://new-in.test", "wss://out.test"]);
  assert_eq!(
    json!(inbox.clone().await.unwrap().tags),
    json!([
      ["r", "wss://both.test/", "write"],
      ["r", "wss://out.test/"],
      ["r", "wss://new-in.test/", "read"]
    ])
  );
  assert_eq!(
    inbox.outboxes(["wss://new-out.test"]).await.unwrap().tags,
    [
      ["r", "wss://out.test/", "read"],
      ["r", "wss://new-in.test/", "read"],
      ["r", "wss://new-out.test/", "write"]
    ]
  );
}

#[tokio::test]
async fn restamping_a_signed_event_does_not_change_its_wire_fields() {
  let alice = signer();
  let signed = EventFactory::from_kind(1)
    .content("hello")
    .sign_with(alice)
    .await
    .unwrap();
  let before = signed.clone();
  let bob = PrivateKeySigner::new();
  let restamped = op::stamp(op::strip_signature(&signed).template, &bob)
    .await
    .unwrap();
  assert_eq!(signed, before);
  assert_eq!(restamped.pubkey, bob.public_key());
  let flat = serde_json::to_value(restamped).unwrap();
  assert!(flat.get("id").is_none());
  assert!(flat.get("sig").is_none());
  for kind in [0, 3, 10000] {
    let mut list = blank_event_template(kind);
    op::include_replaceable_identifier(&mut list, Some("skip"));
    assert!(list.tags.is_empty());
  }
}

#[test]
fn public_tag_operations_accept_converted_events_profiles_and_coordinates_independently() {
  use crate::factory::operations::{modify_public_tags, tag_operations};

  let mut article = event(30023);
  article.pubkey = "a".repeat(64);
  article.tags.push(vec!["d".into(), "essay".into()]);
  let profile = ProfilePointer {
    pubkey: article.pubkey.clone(),
    relays: vec!["hint".into()],
  };
  let event_pointer = EventPointer::from(&article);
  let address = helpers::get_address_pointer_for_event(&article, vec![]).unwrap();
  let coordinate = helpers::get_replaceable_address(&article).unwrap();
  let parsed = helpers::parse_replaceable_address(&coordinate, false).unwrap();
  let mut target = blank_event_template(1);
  modify_public_tags(&mut target, |tags| {
    tag_operations::add_profile_pointer_tag(tags, &profile, Some("ignored"), true);
    tag_operations::add_address_pointer_tag(tags, &parsed, None, true);
    assert_eq!(tags.len(), 2);
    assert_eq!(tags[0], ["p", &article.pubkey, "hint"]);
    assert_eq!(tags[1], ["a", &coordinate]);
    tag_operations::add_event_pointer_tag(tags, &event_pointer, None, true);
    tag_operations::add_address_pointer_tag(tags, &address, None, true);
    assert_eq!(tags.len(), 3);
    assert_eq!(tags[1], ["e", &article.id]);
    assert_eq!(tags[2], ["a", &coordinate]);
    tag_operations::remove_profile_pointer_tag(tags, &profile.pubkey);
    assert_eq!(*tags, [["e", &article.id], ["a", &coordinate]]);
    tag_operations::remove_address_pointer_tag(
      tags,
      &helpers::get_replaceable_address_from_pointer(&address),
    );
    assert_eq!(*tags, [["e", &article.id]]);
    tag_operations::add_address_pointer_tag(tags, &parsed, None, true);
    tag_operations::remove_address_pointer_tag(
      tags,
      &helpers::get_replaceable_address(&article).unwrap(),
    );
    assert_eq!(*tags, [["e", &article.id]]);
    tag_operations::remove_event_pointer_tag(tags, &event_pointer.id);
  });
  assert!(target.tags.is_empty());
  let naddr = helpers::naddr_encode(&address).unwrap();
  op::set_content(&mut target, format!("Read {naddr}"));
  op::repair_nostr_links(&mut target);
  assert_eq!(target.content, format!("Read nostr:{naddr}"));
}

#[tokio::test]
async fn delete_operations_merge_existing_hints_without_copying_reply_markers() {
  let profile = ProfileFactory::create()
    .r#override(json!({}))
    .created(1700000000)
    .sign_with(signer())
    .await
    .unwrap();
  assert_eq!(
    profile.id,
    "3a2b8d6b7fb24a9d026d82268820dc9b43df64c12284668f7bb637825924dcdd"
  );
  let address = format!("0:{}:", profile.pubkey);
  let mut draft = blank_event_template(5);
  draft.tags = vec![
    vec![
      "e".into(),
      profile.id.clone(),
      "wss://hint.test".into(),
      "reply".into(),
    ],
    vec!["a".into(), address.clone(), String::new(), "root".into()],
    vec!["k".into(), "0".into()],
  ];
  op::set_delete_events(&mut draft, &[(&profile).into()]);
  assert_eq!(
    json!(draft.tags),
    json!([
      ["e", profile.id, "wss://hint.test"],
      ["a", address],
      ["k", "0"]
    ])
  );
}
