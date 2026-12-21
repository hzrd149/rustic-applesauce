use super::*;
use crate::helpers::{KnownEvent, KnownUnsignedEvent, MailboxesEvent, ProfileEvent};

macro_rules! check_factory {
  ($factory:expr, $template:ty, $kind:literal) => {{
    let signer = signer();
    let factory = $factory.created(1234567890);
    let template: $template = factory.clone().build_typed().await.unwrap();
    assert_eq!(template.kind, $kind);
    assert_eq!(template.created_at, 1234567890);
    assert_eq!(
      template,
      serde_json::from_value::<$template>(json!(template)).unwrap()
    );
    assert!(serde_json::from_value::<$template>(json!(blank_event_template(1))).is_err());
    let stamped: KnownUnsignedEvent<$kind> = factory
      .clone()
      .stamp_typed_with(signer.clone())
      .await
      .unwrap();
    assert_eq!(stamped.pubkey, signer.public_key());
    assert_eq!(stamped.template, *template);
    let signed: KnownEvent<$kind> = factory
      .clone()
      .sign_typed_with(signer.clone())
      .await
      .unwrap();
    assert_eq!(signed.id, helpers::get_event_hash(&stamped));
    assert!(verify_event(&signed));
    let configured = factory.with_signer(signer);
    assert_eq!(configured.clone().stamp_typed().await.unwrap(), stamped);
    assert_eq!(configured.sign_typed().await.unwrap().id, signed.id);
    signed
  }};
}

#[tokio::test]
async fn typed_profile_templates_keep_metadata_through_stamping_signing_and_edits() {
  let metadata = helpers::TypedProfileContent {
    display_name: Some("Alice".into()),
    lud16: Some("alice@example.org".into()),
    ..Default::default()
  };
  let profile: ProfileEvent = check_factory!(
    ProfileFactory::create().r#override(json!(metadata)),
    ProfileTemplate,
    0
  );
  assert_eq!(
    helpers::get_typed_profile_content(&profile).unwrap(),
    Some(metadata)
  );
  assert_eq!(
    helpers::get_display_name(&profile, None).as_deref(),
    Some("Alice")
  );
  let edited: ProfileTemplate = ProfileFactory::modify(&profile)
    .unwrap()
    .about("hello")
    .build_typed()
    .await
    .unwrap();
  assert_eq!(
    serde_json::from_str::<Value>(&edited.content).unwrap()["about"],
    "hello"
  );
  let empty: ProfileEvent = ProfileFactory::create()
    .sign_typed_with(signer())
    .await
    .unwrap();
  assert_eq!(
    helpers::get_display_name(&empty, None),
    helpers::get_display_name(&*empty, None)
  );
}

#[tokio::test]
async fn typed_mailbox_templates_keep_relay_directions_through_stamping_signing_and_edits() {
  let relay = "wss://relay.example.org/";
  let mailboxes: MailboxesEvent = check_factory!(
    MailboxesFactory::create().add_inbox(relay),
    MailboxesTemplate,
    10002
  );
  assert_eq!(helpers::get_inboxes(&mailboxes), [relay]);
  assert!(helpers::get_outboxes(&mailboxes).is_empty());
  let edited: MailboxesTemplate = MailboxesFactory::modify(&mailboxes)
    .unwrap()
    .add_outbox(relay)
    .build_typed()
    .await
    .unwrap();
  assert_eq!(edited.tags, [["r", relay]]);
}

#[tokio::test]
async fn typed_delete_templates_keep_targets_and_reason_through_stamping_and_signing() {
  let id = "a".repeat(64);
  let delete = check_factory!(
    DeleteFactory::from_events([id.as_str()]).reason("cleanup"),
    DeleteTemplate,
    5
  );
  assert_eq!(delete.content, "cleanup");
  assert_eq!(delete.tags, [["e", &id]]);
}

#[derive(Default)]
struct InvalidSigner(AtomicUsize);

#[async_trait]
impl Signer for InvalidSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(signer().public_key())
  }

  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    let mut event = signer().sign_event(template).await?;
    event.sig.clear();
    Ok(event)
  }
}

#[tokio::test]
async fn typed_factories_reject_kind_changes_before_signer_use_and_validate_the_result() {
  let signer = Arc::new(InvalidSigner::default());
  assert!(
    ProfileFactory::create()
      .update(json!(1))
      .build_typed()
      .await
      .is_err()
  );
  let factory = ProfileFactory::create().transform(|draft| draft.kind = 1);
  let wrong_kind = FactoryError::Invalid("Unexpected event kind for this factory");
  assert_eq!(factory.clone().build_typed().await.unwrap_err(), wrong_kind);
  assert_eq!(
    factory
      .clone()
      .stamp_typed_with(signer.clone())
      .await
      .unwrap_err(),
    wrong_kind
  );
  assert_eq!(
    factory.sign_typed_with(signer.clone()).await.unwrap_err(),
    wrong_kind
  );
  assert_eq!(signer.0.load(Ordering::SeqCst), 0);
  assert_eq!(
    ProfileFactory::create()
      .sign_typed_with(signer.clone())
      .await
      .unwrap_err(),
    FactoryError::Signer(SignerError::InvalidEvent)
  );
  assert_eq!(signer.0.load(Ordering::SeqCst), 2);
  let mut changed = SpySigner::new(false);
  changed.modified_kind = true;
  assert_eq!(
    DeleteFactory::from_events(["target"])
      .sign_typed_with(Arc::new(changed))
      .await
      .unwrap_err(),
    FactoryError::ModifiedKind
  );
  assert_eq!(
    ProfileFactory::create().stamp_typed().await.unwrap_err(),
    FactoryError::MissingSigner
  );
  assert_eq!(
    ProfileFactory::create().sign_typed().await.unwrap_err(),
    FactoryError::MissingSigner
  );
}
