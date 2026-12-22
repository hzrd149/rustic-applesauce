use super::*;
use crate::common::helpers::FileMetadataFields;
use crate::helpers::AddressPointer;

#[test]
fn ndr_uses_only_text_emojis_and_round_trips_imeta_and_replies() {
  let mut definition = wave("wave.png");
  definition.address = Some(AddressPointer {
    kind: 30030,
    pubkey: "a".repeat(64),
    identifier: "pack".into(),
    relays: vec![],
  });
  let extra = Emoji {
    shortcode: "unused".into(),
    url: "https://example.com/unused.png".into(),
    address: None,
  };
  let url = "https://example.com/file";
  let request = NdrSendRequest {
    content: " :wave: :unknown: ".into(),
    reply_to: Some("parent".into()),
    emojis: Some(vec![definition.clone(), extra]),
    attachments: vec![
      FileMetadataFields {
        url: Some(url.into()),
        ..Default::default()
      },
      FileMetadataFields::default(),
      FileMetadataFields {
        url: Some("".into()),
        ..Default::default()
      },
    ],
  };
  let draft = request.build(&[]).unwrap();
  assert_eq!(draft.content, format!(":wave: :unknown:\n{url}"));
  assert_eq!(draft.tags.len(), 3);
  assert_eq!(draft.tags[0], ["imeta", "url https://example.com/file"]);
  assert_eq!(draft.tags[1], ["e", "parent"]);
  assert_eq!(
    draft.tags[2],
    [
      "emoji",
      "wave",
      "https://example.com/wave.png",
      &format!("30030:{}:pack", "a".repeat(64))
    ]
  );
  let mut rumor = Event {
    id: "message".into(),
    pubkey: "a".repeat(64),
    created_at: 100,
    kind: draft.kind,
    tags: draft.tags,
    content: draft.content,
    sig: String::new(),
  };
  rumor.tags.extend([
    vec!["emoji".into()],
    vec!["emoji".into(), "".into(), "url".into()],
    vec!["emoji".into(), "code".into(), "".into()],
  ]);
  let stored = message::stored_message(
    &rumor,
    "peer",
    &rumor.pubkey,
    None,
    NdrDeliveryState::Received,
  );
  assert_eq!(stored.emojis, [definition]);
  assert_eq!(stored.reply_to.as_deref(), Some("parent"));
  assert_eq!(stored.attachments[0].url.as_deref(), Some(url));
  for emojis in [None, Some(vec![])] {
    let draft = NdrSendRequest {
      emojis,
      ..chat(":wave:")
    }
    .build(&[])
    .unwrap();
    assert_eq!(draft.content, ":wave:");
    assert!(draft.tags.is_empty());
  }
}

#[tokio::test]
async fn ndr_unready_sends_preserve_drafts_and_return_to_idle_on_errors() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  let direct = client.conversation("peer");
  let group = client.group("group");
  let saved = MessageDraft {
    content: "retry me".into(),
    ..Default::default()
  };
  direct.set_draft(saved.clone()).await.unwrap();
  group.set_draft(saved.clone()).await.unwrap();
  assert_eq!(
    direct.send_draft(vec![]).await.unwrap_err(),
    MessageError::NotLoaded
  );
  assert!(group.send_draft(vec![]).await.is_err());
  assert!(direct.load_draft().await.unwrap().as_deref() == Some(&saved));
  assert!(
    rx::first_value_from(group.draft())
      .await
      .unwrap()
      .as_deref()
      == Some(&saved)
  );
  assert!(!value(direct.sending()).await);
  assert!(!value(group.sending()).await);
  assert!(group.accept().await.is_err());
  assert_eq!(client.group("group").id(), "group:group");
  assert!(
    client
      .draft_storage()
      .get_item("draft:group:group")
      .await
      .unwrap()
      .is_some()
  );
  let mut errors = watch_errors(&client);
  direct.send_typing();
  assert_eq!(
    errors.next().await.unwrap().operation,
    NdrOperation::Publish
  );
  client.dispose();
}

#[tokio::test]
async fn ndr_direct_and_group_drafts_clear_only_if_unchanged_during_send() {
  let relay = Arc::new(TestRelay::default());
  let alice = new_client(&relay, 1);
  let bob = new_client(&relay, 2);
  tokio::join!(register(&alice), register(&bob));
  let direct = alice.conversation(bob.pubkey());
  let group = alice
    .create_group("drafts", &[bob.pubkey().into()])
    .await
    .unwrap();
  let original = MessageDraft {
    content: "submitted".into(),
    reply_to: Some("ancestor".into()),
    ..Default::default()
  };
  let edited = MessageDraft {
    content: "edit during publication".into(),
    ..Default::default()
  };

  direct.set_draft(original.clone()).await.unwrap();
  let handoff = alice.0.transaction.lock().await;
  let (result, ()) = tokio::join!(direct.send_draft(vec![]), async {
    assert!(until(direct.sending(), |sending| *sending).await);
    alice
      .conversation(bob.pubkey())
      .set_draft(edited.clone())
      .await
      .unwrap();
    drop(handoff);
  });
  result.unwrap();
  assert!(direct.load_draft().await.unwrap().as_deref() == Some(&edited));
  assert!(!value(direct.sending()).await);
  assert_eq!(
    value(direct.last_message())
      .await
      .unwrap()
      .reply_to
      .as_deref(),
    Some("ancestor")
  );
  direct.send_draft(vec![]).await.unwrap();
  assert!(
    rx::first_value_from(direct.draft())
      .await
      .unwrap()
      .is_none()
  );
  assert!(
    alice
      .draft_storage()
      .get_item(&format!("draft:{}", direct.id()))
      .await
      .unwrap()
      .is_none()
  );

  group.set_draft(original).await.unwrap();
  let handoff = alice.0.transaction.lock().await;
  let (result, ()) = tokio::join!(group.send_draft(vec![]), async {
    assert!(until(group.sending(), |sending| *sending).await);
    alice
      .group(group.group_id())
      .set_draft(edited.clone())
      .await
      .unwrap();
    drop(handoff);
  });
  result.unwrap();
  assert_eq!(
    rx::first_value_from(group.draft())
      .await
      .unwrap()
      .unwrap()
      .content,
    edited.content
  );
  assert!(!value(group.sending()).await);
  group.send_draft(vec![]).await.unwrap();
  assert!(rx::first_value_from(group.draft()).await.unwrap().is_none());
  assert!(
    alice
      .draft_storage()
      .get_item(&format!("draft:{}", group.id()))
      .await
      .unwrap()
      .is_none()
  );
  alice.dispose();
  bob.dispose();
}

#[tokio::test]
async fn ndr_overlapping_submissions_share_sending_state_and_allow_attachment_only_drafts() {
  let relay = Arc::new(TestRelay::default());
  let client = new_client(&relay, 1);
  register(&client).await;
  let peer = signer(2).public_key();
  let direct = client.conversation(&peer);
  let group = client
    .create_group("team", std::slice::from_ref(&peer))
    .await
    .unwrap();
  let state = client.chat_state(false, &peer);
  let first = state.track();
  let second = state.track();
  assert!(value(direct.sending()).await);
  drop(first);
  assert!(value(direct.sending()).await);
  drop(second);
  assert!(!value(direct.sending()).await);

  let file = FileMetadataFields {
    url: Some("https://example.com/image".into()),
    ..Default::default()
  };
  direct.send_draft(vec![file.clone()]).await.unwrap();
  group.send_draft(vec![file.clone()]).await.unwrap();
  for last in [
    value(direct.last_message()).await,
    value(group.last_message()).await,
  ] {
    assert_eq!(last.unwrap().content, file.url.as_ref().unwrap().as_str());
  }
  client.dispose();
}
