use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use tokio::sync::Notify;

use super::*;
use crate::{factory::UnsignedEvent, signers::SignerError};

struct Switchable {
  active: Mutex<PrivateKeySigner>,
  known: bool,
  discoveries: AtomicUsize,
}

#[async_trait]
impl Signer for Switchable {
  fn get_known_public_key(&self) -> Option<String> {
    self.known.then(|| self.active.lock().public_key())
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.discoveries.fetch_add(1, Ordering::SeqCst);
    Ok(self.active.lock().public_key())
  }

  async fn sign_event(&self, draft: EventTemplate) -> Result<Event, SignerError> {
    let signer = self.active.lock().clone();
    signer.sign_event(draft).await
  }
}

#[tokio::test]
async fn context_tracks_proxy_identity_without_waking_known_accounts() {
  for known in [true, false] {
    let proxy = Arc::new(Switchable {
      active: Mutex::new(PrivateKeySigner::new()),
      known,
      discoveries: AtomicUsize::new(0),
    });
    let runner = ActionHub::new(EventStore::new(), proxy.clone());
    let first = runner.context().await.unwrap();
    let same = runner.context().await.unwrap();
    assert!(first.ptr_eq(&same));
    assert!(Arc::ptr_eq(&first.signer, &runner.signer));
    assert_eq!(first.user, same.user);
    assert_eq!(first.pubkey, first.user.pubkey());
    let key = PrivateKeySigner::new();
    *proxy.active.lock() = key.clone();
    let switched = runner.context().await.unwrap();
    assert!(!first.ptr_eq(&switched));
    assert_ne!(switched.user, first.user);
    assert_eq!(switched.user.pubkey(), key.public_key());
    assert_eq!(
      proxy.discoveries.load(Ordering::SeqCst),
      if known { 0 } else { 3 }
    );
    assert!(matches!(
      first
        .sign_factory(crate::factory::EventFactory::from_kind(1))
        .await,
      Err(ActionError::AccountChanged)
    ));
    assert_eq!(
      first
        .run(send_wrapped_message(
          key.public_key(),
          "wrong account",
          Default::default()
        ))
        .await,
      Err(ActionError::AccountChanged)
    );
    let draft = UnsignedEvent {
      pubkey: key.public_key(),
      template: blank_event_template(1),
    };
    assert_eq!(
      first.sign(draft.template.clone()).await,
      Err(ActionError::AccountChanged)
    );
    assert_eq!(
      first.sign_unsigned(draft.clone()).await,
      Err(ActionError::AccountChanged)
    );
    assert_eq!(
      switched.sign_unsigned(draft).await.unwrap().pubkey,
      key.public_key()
    );
  }
}

fn one_note() -> Action {
  Action::new(|ctx| async move {
    let signed = ctx.sign(blank_event_template(1)).await?;
    ctx.publish(signed, Some(vec!["wss://relay".into()])).await
  })
}

#[tokio::test]
async fn cached_contexts_follow_configuration_changes_and_release_the_signer() {
  let signer = PrivateKeySigner::new();
  let mut runner = ActionRunner::new(EventStore::new(), Arc::new(signer.clone()));
  let first = runner.context().await.unwrap();
  runner.events = EventStore::new();
  let moved = runner.context().await.unwrap();
  assert!(!first.ptr_eq(&moved));
  assert!(moved.events.ptr_eq(&runner.events));
  runner.signer = Arc::new(signer);
  let replaced = runner.context().await.unwrap();
  assert!(!moved.ptr_eq(&replaced));
  assert!(Arc::ptr_eq(&runner.signer, &replaced.signer));
  let weak = Arc::downgrade(&runner.signer);
  runner.save_to_store = false;
  let unsaved = runner.context().await.unwrap();
  assert!(!replaced.ptr_eq(&unsaved));
  let publishing = runner.clone().with_sync_publisher(|_, _| {});
  assert!(!unsaved.ptr_eq(&publishing.context().await.unwrap()));
  publishing.run(one_note()).await.unwrap();
  assert_eq!(publishing.events.size(), 0);
  assert!(unsaved.ptr_eq(&runner.context().await.unwrap()));
  drop((publishing, unsaved, replaced, runner));
  assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn publishers_see_stored_events_before_acknowledgement() {
  let runner = runner();
  assert!(runner.save_to_store);
  assert_eq!(
    runner.run(one_note()).await,
    Err(ActionError::MissingPublisher)
  );
  assert_eq!(
    runner.publish_many(vec![], None).await,
    Err(ActionError::MissingPublisher)
  );
  assert_eq!(runner.events.size(), 0);
  let in_flight = Arc::new(Notify::new());
  let release = Arc::new(Notify::new());
  let run = runner.clone().with_publisher({
    let in_flight = in_flight.clone();
    let release = release.clone();
    let store = runner.events.clone();
    move |event, relays| {
      assert_eq!(relays, Some(vec!["wss://relay".into()]));
      assert_eq!(store.get_event(&event.id), Some(event));
      in_flight.notify_one();
      let release = release.clone();
      async move {
        release.notified().await;
        Err(ActionError::Publish("rejected".into()))
      }
    }
  });
  let task = tokio::spawn(async move { run.run(one_note()).await });
  in_flight.notified().await;
  assert_eq!(runner.events.size(), 1);
  assert!(!task.is_finished());
  release.notify_one();
  assert_eq!(
    task.await.unwrap(),
    Err(ActionError::Publish("rejected".into()))
  );
  assert_eq!(runner.events.size(), 1);
}

#[derive(Default)]
struct Pool(Mutex<Vec<Event>>);

#[async_trait]
impl PublishMethod for Pool {
  async fn publish(&self, event: Event, _: Option<Vec<String>>) -> Result<(), ActionError> {
    self.0.lock().push(event);
    Ok(())
  }
}

#[tokio::test]
async fn publisher_objects_sync_callbacks_and_observables_can_disable_local_writes() {
  let pool = Arc::new(Pool::default());
  let mut runner = runner().with_publish_method(pool.clone());
  runner.save_to_store = false;
  runner.run(one_note()).await.unwrap();
  assert_eq!(pool.0.lock().len(), 1);
  assert_eq!(runner.events.size(), 0);
  let sync = runner.clone().with_sync_publisher({
    let pool = pool.clone();
    move |event, _| pool.0.lock().push(event)
  });
  sync.run(one_note()).await.unwrap();
  assert_eq!(pool.0.lock().len(), 2);
  let runner = runner.with_observable_publisher(|_, _| rx::of(true));
  runner.run(one_note()).await.unwrap();
  let failed = runner
    .clone()
    .with_observable_publisher(|_, _| rx::throw_error::<(), _>("rejected"));
  assert_eq!(
    failed.run(one_note()).await,
    Err(ActionError::Publish("rejected".into()))
  );
  let empty = runner
    .clone()
    .with_observable_publisher(|_, _| rx::empty::<()>());
  assert_eq!(
    empty.run(one_note()).await,
    Err(ActionError::Publish("no elements in sequence".into()))
  );
  let output = collect(&runner, one_note()).await.unwrap();
  assert_eq!(output.len(), 1);
  assert_eq!(runner.events.size(), 0);
}

#[tokio::test]
async fn execution_is_cold_reusable_and_keeps_nested_actions_off_the_network() {
  let runner = runner().with_sync_publisher(|_, _| panic!("exec attempted relay publish"));
  let calls = Arc::new(AtomicUsize::new(0));
  let action = Action::new({
    let calls = calls.clone();
    move |ctx| {
      calls.fetch_add(1, Ordering::SeqCst);
      async move {
        ctx.run(one_note()).await?;
        let mut batch = Vec::new();
        for kind in [11, 12, 13] {
          batch.push(ctx.sign(blank_event_template(kind)).await?);
        }
        ctx.publish_many(batch, None).await
      }
    }
  });
  let source = runner.exec(action);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  for round in 1..=2 {
    let events = rx::try_bounded(source.clone(), Capacity::new(4).unwrap())
      .map(|event| event.unwrap().kind)
      .collect::<Vec<_>>()
      .await;
    assert_eq!(events, vec![1, 11, 12, 13]);
    assert_eq!(calls.load(Ordering::SeqCst), round);
  }
  assert!(runner.events.size() >= 4);
}

#[tokio::test]
async fn exec_delivers_events_before_errors_and_closes_escaped_contexts() {
  let runner = runner();
  let held = Arc::new(Mutex::new(None));
  let action = Action::new({
    let held = held.clone();
    move |ctx| {
      *held.lock() = Some(ctx.clone());
      async move {
        ctx.run(one_note()).await?;
        Err(ActionError::Invalid("after"))
      }
    }
  });
  let mut events = rx::try_bounded(runner.exec(action), Capacity::new(2).unwrap());
  let first = events.next().await.unwrap().unwrap();
  assert!(runner.events.has_event(&first.id));
  assert_eq!(
    events.next().await,
    Some(Err(DeliveryError::Source(ActionError::Invalid("after"))))
  );
  assert_eq!(events.next().await, None);
  let closed = held.lock().take().unwrap();
  assert_eq!(
    closed.publish_cached(first.into(), None).await,
    Err(ActionError::Closed)
  );
}

#[tokio::test(start_paused = true)]
async fn large_batches_bound_in_flight_publishes_and_exec_preserves_input_order() {
  let base = runner();
  let mut batch = Vec::new();
  for kind in 500..535 {
    batch.push(signed(&base, kind, vec![], "batch").await);
  }
  let active = Arc::new(AtomicUsize::new(0));
  let peak = Arc::new(AtomicUsize::new(0));
  let completed = Arc::new(AtomicUsize::new(0));
  let runner = base.with_publisher({
    let active = active.clone();
    let peak = peak.clone();
    let completed = completed.clone();
    move |event, _| {
      let active = active.clone();
      let peak = peak.clone();
      let completed = completed.clone();
      async move {
        peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        active.fetch_sub(1, Ordering::SeqCst);
        completed.fetch_add(1, Ordering::SeqCst);
        if event.kind == 517 {
          return Err(ActionError::Publish("rejected".into()));
        }
        Ok(())
      }
    }
  });
  let action = Action::new({
    let batch = batch.clone();
    move |ctx| {
      let batch = batch.clone();
      async move { ctx.publish_many(batch, None).await }
    }
  });
  assert_eq!(
    runner.run(action.clone()).await,
    Err(ActionError::Publish("rejected".into()))
  );
  assert_eq!(peak.load(Ordering::SeqCst), 16);
  assert_eq!(active.load(Ordering::SeqCst), 0);
  assert_eq!(completed.load(Ordering::SeqCst), batch.len());
  assert_eq!(runner.events.size(), batch.len());
  assert_eq!(collect(&runner, action).await.unwrap(), batch);
  assert_eq!(completed.load(Ordering::SeqCst), batch.len());
}

#[tokio::test]
async fn unsubscribing_cancels_the_in_flight_action() {
  struct Completion(Arc<Notify>);
  impl Drop for Completion {
    fn drop(&mut self) {
      self.0.notify_one();
    }
  }
  let runner = runner();
  let cancelled = Arc::new(Notify::new());
  let action = Action::new({
    let cancelled = cancelled.clone();
    move |ctx| {
      let guard = Completion(cancelled.clone());
      async move {
        let _guard = guard;
        ctx.run(one_note()).await?;
        std::future::pending().await
      }
    }
  });
  let mut events = rx::try_bounded(runner.exec(action), Capacity::new(1).unwrap());
  events.next().await.unwrap().unwrap();
  drop(events);
  tokio::time::timeout(std::time::Duration::from_secs(2), cancelled.notified())
    .await
    .unwrap();
}

struct UnavailableSigner(Option<String>);

#[async_trait]
impl Signer for UnavailableSigner {
  fn get_known_public_key(&self) -> Option<String> {
    self.0.clone()
  }

  async fn get_public_key(&self) -> Result<String, SignerError> {
    Err(SignerError::Rejected)
  }
}

#[tokio::test(start_paused = true)]
async fn malformed_authors_in_an_unverified_store_are_rejected_before_signing() {
  let pubkey = "A".repeat(64);
  let runner = ActionRunner::new(
    EventStore::unverified(),
    Arc::new(UnavailableSigner(Some(pubkey.clone()))),
  );
  for kind in [0, 10002] {
    runner.events.add(Event {
      kind,
      pubkey: pubkey.clone(),
      id: format!("{kind:064x}"),
      created_at: 1,
      tags: vec![],
      content: "{}".into(),
      sig: String::new(),
    });
  }
  for (action, error) in [
    (
      update_profile(serde_json::json!({})),
      "Event is not a profile event",
    ),
    (
      add_outbox_relay("wss://out.test/"),
      "Event is not a relay list",
    ),
  ] {
    assert_eq!(
      collect(&runner, action).await,
      Err(ActionError::Factory(crate::factory::FactoryError::Invalid(
        error
      )))
    );
  }
}

#[tokio::test(start_paused = true)]
async fn discovery_identity_signing_and_encryption_errors_reach_subscribers_before_publication() {
  let mut runner = ActionRunner::new(EventStore::new(), Arc::new(UnavailableSigner(None)));
  assert_eq!(
    collect(&runner, one_note()).await,
    Err(ActionError::Signer(SignerError::Rejected))
  );
  runner.signer = Arc::new(UnavailableSigner(Some("bad".into())));
  assert_eq!(
    collect(&runner, one_note()).await,
    Err(ActionError::Cast(crate::casts::CastError::InvalidPubkey))
  );
  let key = PrivateKeySigner::new().public_key();
  runner.signer = Arc::new(UnavailableSigner(Some(key.clone())));
  assert_eq!(
    collect(&runner, one_note()).await,
    Err(ActionError::Signer(SignerError::Unsupported))
  );
  let wrap = gift_wrap_message_to_participants(blank_event_template(14), Default::default());
  assert_eq!(
    collect(&runner, wrap).await,
    Err(ActionError::Factory(crate::factory::FactoryError::Signer(
      SignerError::Unsupported
    )))
  );
  let invalid = crate::factory::EventFactory::from_kind(14)
    .try_transform(|_| Err(crate::factory::FactoryError::Invalid("invalid rumor")));
  let wrap = gift_wrap_message_to_participants(invalid, Default::default());
  assert_eq!(
    collect(&runner, wrap).await,
    Err(ActionError::Factory(crate::factory::FactoryError::Invalid(
      "invalid rumor"
    )))
  );
  assert_eq!(
    collect(
      &runner,
      send_legacy_message(&key, "private", Default::default())
    )
    .await,
    Err(ActionError::Factory(crate::factory::FactoryError::Signer(
      SignerError::Unsupported
    )))
  );
  let operation =
    Action::new(
      |ctx| async move { Err(ActionError::Operation(format!("failed for {}", ctx.pubkey))) },
    );
  let result = collect(&runner, operation).await.unwrap_err();
  assert_eq!(result.to_string(), format!("failed for {key}"));
  assert_eq!(runner.events.size(), 0);
}

#[tokio::test]
async fn repeated_runs_share_the_active_user_store_and_signer() {
  let runner = runner();
  let snapshots = Arc::new(Mutex::new(Vec::new()));
  let build = || {
    Action::new({
      let snapshots = snapshots.clone();
      move |ctx| {
        let snapshots = snapshots.clone();
        async move {
          let signed = ctx.sign(blank_event_template(1)).await?;
          assert_eq!(ctx.pubkey, signed.pubkey);
          assert_eq!(ctx.pubkey, ctx.user.pubkey());
          snapshots.lock().push(ctx);
          Ok(())
        }
      }
    })
  };
  runner.run(build()).await.unwrap();
  runner.run(build()).await.unwrap();
  let contexts = snapshots.lock();
  assert!(contexts[0].ptr_eq(&contexts[1]));
  assert_eq!(contexts[0].user, contexts[1].user);
  for ctx in contexts.iter() {
    assert!(ctx.events.ptr_eq(&runner.events));
    assert!(Arc::ptr_eq(&ctx.signer, &runner.signer));
  }
}
