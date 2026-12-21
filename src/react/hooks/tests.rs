use super::*;
use crate::{
  accounts::ReadonlyAccount,
  factory::blank_event_template,
  rx::{Observer, Subject, ValueError, last_value_from, of, try_bounded},
  signers::{PrivateKeySigner, ReadonlySigner, SignerError},
  streams::Capacity,
};
use futures_util::{FutureExt, StreamExt};
use parking_lot::Mutex;
use std::collections::BTreeMap;

#[derive(Default)]
struct Services {
  manager: Arc<AccountManager>,
  store: Arc<EventStore>,
}

impl Services {
  fn runner(&self) -> Arc<ActionRunner> {
    Arc::new(ActionRunner::new(
      (*self.store).clone(),
      Arc::new(PrivateKeySigner::new()),
    ))
  }
}

#[test]
fn required_hooks_report_the_exact_missing_provider_and_optional_accounts_are_absent() {
  let absent = Providers::default();
  assert_eq!(
    use_account_manager(&absent).err().unwrap().to_string(),
    "Missing AccountsProvider"
  );
  assert_eq!(
    use_action_runner(&absent).err().unwrap().to_string(),
    "Missing ActionsProvider"
  );
  assert_eq!(
    use_event_store(&absent).err().unwrap().to_string(),
    "Missing EventStoreProvider"
  );
  assert!(use_account_manager_optional(&absent).is_none());
  assert_eq!(use_accounts(&absent).err(), Some(ProviderError::Accounts));
  assert_eq!(
    use_active_account(&absent).err(),
    Some(ProviderError::Accounts)
  );
  assert_eq!(
    use_action(&absent, action, None).err(),
    Some(ProviderError::Actions)
  );
}

#[test]
fn nearest_providers_and_replaced_contexts_preserve_service_identity_and_restore_parents() {
  let outer = Services::default();
  let first = outer.runner();
  let inner = Services::default();
  let second = inner.runner();
  let install = |scope: &Providers, services: &Services, runner: &Arc<ActionRunner>| {
    let scope = event_store_provider(scope, services.store.clone());
    let scope = accounts_provider(&scope, Some(services.manager.clone()));
    actions_provider(&scope, Some(runner.clone()))
  };
  let check = |scope: &Providers, services: &Services, runner: &Arc<ActionRunner>| {
    assert!(Arc::ptr_eq(
      use_account_manager(scope).unwrap(),
      &services.manager
    ));
    assert!(Arc::ptr_eq(use_action_runner(scope).unwrap(), runner));
    assert!(Arc::ptr_eq(
      use_event_store(scope).unwrap(),
      &services.store
    ));
    assert!(Arc::ptr_eq(
      ACCOUNTS_CONTEXT.get(scope).unwrap(),
      &services.manager
    ));
    assert!(Arc::ptr_eq(ACTIONS_CONTEXT.get(scope).unwrap(), runner));
    assert!(Arc::ptr_eq(
      EVENT_STORE_CONTEXT.get(scope).unwrap(),
      &services.store
    ));
  };

  let root = Providers::default();
  let parent = install(&root, &outer, &first);
  check(&parent, &outer, &first);
  let replacement = install(&root, &inner, &second);
  check(&replacement, &inner, &second);
  let nested = install(&parent, &inner, &second);
  check(&nested, &inner, &second);
  let hidden = actions_provider(&accounts_provider(&nested, None), None);
  assert!(use_account_manager_optional(&hidden).is_none());
  assert!(use_action_runner(&hidden).is_err());
  assert!(Arc::ptr_eq(use_event_store(&hidden).unwrap(), &inner.store));
  drop((hidden, nested));
  check(&parent, &outer, &first);
}

#[tokio::test]
async fn account_hooks_read_eager_snapshots_and_follow_add_select_clear_and_remove() {
  let manager = Arc::new(AccountManager::new());
  let scope = accounts_provider(&Providers::default(), Some(manager.clone()));
  let mut accounts = use_accounts(&scope).unwrap();
  let mut active = use_active_account(&scope).unwrap();
  assert_eq!(accounts.snapshot(), Ok(Some(vec![])));
  assert_eq!(active.snapshot(), Ok(Some(None)));
  let added = ReadonlyAccount::from_pubkey(&"ab".repeat(32)).unwrap();
  assert!(manager.add_account(&added));
  assert_eq!(
    accounts.changed().await,
    Some(Ok(Some(vec![BaseAccount::from(&added)])))
  );
  manager.set_active(&added).unwrap();
  assert_eq!(
    active.changed().await,
    Some(Ok(Some(Some(BaseAccount::from(&added)))))
  );
  manager.clear_active();
  assert_eq!(active.changed().await, Some(Ok(Some(None))));
  assert!(manager.remove_account(added.id()));
  assert_eq!(accounts.changed().await, Some(Ok(Some(vec![]))));
}

#[tokio::test]
async fn model_hook_scopes_dependencies_to_store_model_and_arguments_and_unsubscribes_on_absence() {
  let first = event_store_provider(&Providers::default(), Arc::new(EventStore::new()));
  let other = event_store_provider(&Providers::default(), Arc::new(EventStore::new()));
  let mut memo = EventModel::default();
  let mut built = Vec::new();
  for (scope, name, args) in [
    (&first, "one", None),
    (&first, "one", Some(1)),
    (&first, "one", Some(1)),
    (&first, "two", Some(1)),
    (&first, "two", Some(2)),
    (&other, "two", Some(2)),
    (&other, "two", None),
  ] {
    let value = use_event_model(&mut memo, scope, name, args, |store, n| {
      assert!(std::ptr::eq(
        store,
        use_event_store(scope).unwrap().as_ref()
      ));
      built.push((name, n));
      of(n)
    })
    .unwrap();
    assert_eq!(value, args);
  }
  assert_eq!(built, [("one", 1), ("two", 1), ("two", 2), ("two", 2)]);

  let mut feed = Subject::<i32>::shared();
  let result = use_event_model(&mut memo, &first, "live", Some(()), |_, _| {
    feed.clone().into_cloneable_boxed()
  });
  assert_eq!(result.unwrap(), None);
  let _ = feed.on_next(7);
  assert_eq!(memo.state_mut().unwrap().changed().await, Some(Ok(Some(7))));
  let result = use_event_model(&mut memo, &first, "new", Some(()), |_, _| of(8));
  assert_eq!(result.unwrap(), Some(8));
  let _ = feed.on_next(9);
  assert_eq!(memo.state_mut().unwrap().snapshot(), Ok(Some(8)));

  let mut builds = 0;
  for args in [
    indexmap::indexmap! { "x" => 1, "y" => 2 },
    indexmap::indexmap! { "y" => 2, "x" => 1 },
  ] {
    let value = use_event_model(&mut memo, &first, "mapped", Some(args), |_, args| {
      builds += 1;
      of(args["x"] + args["y"])
    });
    assert_eq!(value.unwrap(), Some(3));
  }
  assert_eq!(builds, 1);
}

#[test]
fn model_hook_returns_typed_errors_for_missing_context_and_unserializable_keys() {
  let mut memo = EventModel::default();
  let scope = event_store_provider(&Providers::default(), Arc::new(EventStore::new()));
  let mut read = |scope: &Providers, args: BTreeMap<(u8, u8), u8>| {
    use_event_model(&mut memo, scope, "keys", Some(args), |_, args| {
      of(args.len())
    })
  };
  assert_eq!(read(&scope, BTreeMap::new()).unwrap(), Some(0));
  let missing = read(&Providers::default(), BTreeMap::new()).unwrap_err();
  assert_eq!(missing.to_string(), "Missing EventStoreProvider");
  let bad = read(&scope, BTreeMap::from([((1, 2), 3)])).unwrap_err();
  assert!(bad.to_string().starts_with("invalid model arguments:"));
}

fn action(value: u8) -> Action {
  Action::new(move |ctx| async move {
    match value {
      0 => Err(ActionError::Invalid("rejected")),
      u8::MAX => std::future::pending().await,
      n => {
        let mut template = blank_event_template(1);
        template.content = n.to_string();
        let event = ctx.sign(template).await?;
        ctx.publish(event, None).await
      }
    }
  })
}

#[tokio::test]
async fn action_run_uses_the_latest_static_arguments_and_resets_loading_on_error_or_cancellation() {
  let published = Arc::new(Mutex::new(Vec::new()));
  let sink = published.clone();
  let runner = ActionRunner::new(EventStore::new(), Arc::new(PrivateKeySigner::new()))
    .with_sync_publisher(move |event, _| sink.lock().push(event.content));
  let scope = actions_provider(&Providers::default(), Some(Arc::new(runner)));
  let mut hook = use_action(&scope, action, Some(3)).unwrap();
  let mut busy = hook.loading_changes();
  assert_eq!(busy.next().await, Some(false));
  let running = hook.run(9);
  assert!(hook.loading());
  assert_eq!(busy.next().await, Some(true));
  // A render can update defaults while an earlier action still owns its arguments.
  hook.set_args(Some(5));
  running.await.unwrap();
  assert_eq!(busy.next().await, Some(false));
  hook.run(0).await.unwrap();
  hook.set_args(None);
  hook.run(9).await.unwrap();
  assert_eq!(*published.lock(), ["3", "5", "9"]);
  assert_eq!(hook.run(0).await, Err(ActionError::Invalid("rejected")));
  assert!(!hook.loading());
  let mut blocked = Box::pin(hook.run(u8::MAX));
  assert!(blocked.as_mut().now_or_never().is_none());
  assert!(hook.loading());
  drop(blocked);
  assert!(!hook.loading());

  let readonly = ReadonlySigner::new(&"ab".repeat(32)).unwrap();
  let runner = Arc::new(ActionRunner::new(EventStore::new(), Arc::new(readonly)));
  let scope = actions_provider(&scope, Some(runner));
  let hook = use_action(&scope, action, None).unwrap();
  assert_eq!(
    hook.run(1).await,
    Err(ActionError::Signer(SignerError::Unsupported))
  );
  assert!(!hook.loading());
}

#[tokio::test]
async fn action_exec_sets_loading_on_call_and_clears_on_each_subscriber_finalization() {
  let runner = ActionRunner::new(EventStore::new(), Arc::new(PrivateKeySigner::new()))
    .with_sync_publisher(|event, _| assert_eq!(event.content, "9"));
  let scope = actions_provider(&Providers::default(), Some(Arc::new(runner)));
  let mut hook = use_action(&scope, action, Some(5)).unwrap();
  let execution = hook.exec(7);
  assert!(hook.loading());
  let reply = last_value_from(execution.clone()).await.unwrap();
  assert_eq!(reply.content, "5");
  assert!(!hook.loading());
  let second = last_value_from(execution).await.unwrap();
  assert_eq!(second.content, "5");
  assert!(!hook.loading());
  hook.set_args(None);
  assert_eq!(
    last_value_from(hook.exec(0)).await,
    Err(ValueError::Source(ActionError::Invalid("rejected")))
  );
  assert!(!hook.loading());
  let abandoned = hook.exec(1);
  assert!(hook.loading());
  drop(abandoned);
  // An observable that is never subscribed has no RxJS finalize callback.
  assert!(hook.loading());

  let pending = hook.exec(u8::MAX);
  let mut first = try_bounded(pending.clone(), Capacity::new(1).unwrap());
  let mut second = try_bounded(pending, Capacity::new(1).unwrap());
  assert!(first.next().now_or_never().is_none());
  assert!(second.next().now_or_never().is_none());
  drop(first);
  assert!(!hook.loading());
  let mut still_running = Box::pin(hook.run(u8::MAX));
  assert!(still_running.as_mut().now_or_never().is_none());
  assert!(hook.loading());
  drop(second);
  assert!(!hook.loading());
  let completed = hook.run(9);
  assert!(hook.loading());
  completed.await.unwrap();
  assert!(!hook.loading());
  drop(still_running);
}
