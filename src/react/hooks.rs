mod render;
pub use render::*;
mod observable;
pub use observable::*;
use std::sync::Arc;

use serde::Serialize;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

use super::providers::*;
pub use super::state::*;
use crate::{
  Event,
  accounts::{AccountManager, BaseAccount},
  actions::{Action, ActionBuilder, ActionError, ActionRunner},
  rx::{ObservableExt, Rx},
  store::EventStore,
};

pub fn use_account_manager_optional(providers: &Providers) -> Option<&Arc<AccountManager>> {
  ACCOUNTS_CONTEXT.get(providers)
}

pub fn use_account_manager(providers: &Providers) -> Result<&Arc<AccountManager>, ProviderError> {
  use_account_manager_optional(providers).ok_or(ProviderError::Accounts)
}

pub fn use_action_runner(providers: &Providers) -> Result<&Arc<ActionRunner>, ProviderError> {
  ACTIONS_CONTEXT.get(providers).ok_or(ProviderError::Actions)
}

pub fn use_event_store(providers: &Providers) -> Result<&Arc<EventStore>, ProviderError> {
  EVENT_STORE_CONTEXT
    .get(providers)
    .ok_or(ProviderError::EventStore)
}

pub fn use_accounts(
  providers: &Providers,
) -> Result<ObservableState<Vec<BaseAccount>>, ProviderError> {
  Ok(use_observable_state(
    use_account_manager(providers)?.accounts_stream(),
  ))
}

pub fn use_active_account(
  providers: &Providers,
) -> Result<ObservableState<Option<BaseAccount>>, ProviderError> {
  Ok(use_observable_state(
    use_account_manager(providers)?.active_stream(),
  ))
}

#[derive(Debug, thiserror::Error)]
pub enum ModelError {
  #[error(transparent)]
  Provider(#[from] ProviderError),
  #[error("invalid model arguments: {0}")]
  Arguments(#[from] serde_json::Error),
}

pub struct ModelDependencies {
  store: Arc<EventStore>,
  key: Option<String>,
}

impl PartialEq for ModelDependencies {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.store, &other.store) && self.key == other.key
  }
}

pub type EventModel<T> = ObservableMemo<ModelDependencies, T>;

pub fn use_event_model<A, T>(
  memo: &mut EventModel<T>,
  providers: &Providers,
  model_name: &str,
  args: Option<A>,
  build: impl FnOnce(&EventStore, A) -> Rx<T>,
) -> Result<Option<T>, ModelError>
where
  A: Serialize,
  T: Clone + PartialEq + Send + Sync + 'static,
{
  let store = use_event_store(providers)?;
  // The model's explicit name stands in for JS function identity. Canonical
  // JSON keeps map argument ordering from churning the store subscription.
  let key = args
    .as_ref()
    .map(|args| serde_json::to_value((model_name, args)))
    .transpose()?
    .map(|mut value| {
      value.sort_all_objects();
      format!("react:{value}")
    });
  let dependencies = ModelDependencies {
    store: store.clone(),
    key: key.clone(),
  };
  let Ok(value) = use_observable_memo(memo, dependencies, || {
    let (key, args) = key.zip(args)?;
    Some(store.model(key, |store| build(store, args)))
  });
  Ok(value)
}

#[derive(Clone)]
struct Activity(watch::Sender<bool>);

impl Activity {
  fn set(&self, loading: bool) {
    self
      .0
      .send_if_modified(|current| std::mem::replace(current, loading) != loading);
  }
}

struct Loading(Activity);

impl Drop for Loading {
  fn drop(&mut self) {
    self.0.set(false);
  }
}

pub struct UseActionResult<Args> {
  runner: Arc<ActionRunner>,
  build: ActionBuilder<Args>,
  args: Option<Args>,
  activity: Activity,
}

pub fn use_action<Args>(
  providers: &Providers,
  build: impl Fn(Args) -> Action + Send + Sync + 'static,
  args: Option<Args>,
) -> Result<UseActionResult<Args>, ProviderError> {
  Ok(UseActionResult {
    runner: use_action_runner(providers)?.clone(),
    build: Arc::new(build),
    args,
    activity: Activity(watch::channel(false).0),
  })
}

impl<Args: Clone> UseActionResult<Args> {
  pub fn set_args(&mut self, args: Option<Args>) {
    self.args = args;
  }

  pub fn loading(&self) -> bool {
    *self.activity.0.borrow()
  }

  pub fn loading_changes(&self) -> WatchStream<bool> {
    WatchStream::new(self.activity.0.subscribe())
  }

  pub fn run(
    &self,
    args: Args,
  ) -> impl Future<Output = Result<(), ActionError>> + Send + 'static + use<Args> {
    self.activity.set(true);
    let loading = Loading(self.activity.clone());
    let runner = self.runner.clone();
    let action = (self.build)(self.args.clone().unwrap_or(args));
    async move {
      let result = runner.run(action).await;
      drop(loading);
      result
    }
  }

  pub fn exec(&self, args: Args) -> Rx<Event, ActionError> {
    // useAction sets loading when exec is called. Every subscription has
    // its own finalize, even when other subscribers are still active.
    let action = (self.build)(self.args.clone().unwrap_or(args));
    self.activity.set(true);
    let activity = self.activity.clone();
    self
      .runner
      .exec(action)
      .do_finally(move || activity.set(false))
      .into_cloneable_boxed()
  }
}

#[cfg(test)]
mod tests;
