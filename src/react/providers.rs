use std::sync::Arc;

use crate::{accounts::AccountManager, actions::ActionRunner, store::EventStore};

#[derive(Default, Clone)]
pub struct Providers {
  accounts: Option<Arc<AccountManager>>,
  actions: Option<Arc<ActionRunner>>,
  store: Option<Arc<EventStore>>,
}

pub struct Context<T>(fn(&Providers) -> Option<&Arc<T>>);

impl<T> Context<T> {
  pub fn get<'a>(&self, providers: &'a Providers) -> Option<&'a Arc<T>> {
    (self.0)(providers)
  }
}

pub const ACCOUNTS_CONTEXT: Context<AccountManager> = Context(|scope| scope.accounts.as_ref());
pub const ACTIONS_CONTEXT: Context<ActionRunner> = Context(|scope| scope.actions.as_ref());
pub const EVENT_STORE_CONTEXT: Context<EventStore> = Context(|scope| scope.store.as_ref());

pub fn accounts_provider(parent: &Providers, manager: Option<Arc<AccountManager>>) -> Providers {
  Providers {
    accounts: manager,
    ..parent.clone()
  }
}

pub fn actions_provider(parent: &Providers, runner: Option<Arc<ActionRunner>>) -> Providers {
  Providers {
    actions: runner,
    ..parent.clone()
  }
}

pub fn event_store_provider(parent: &Providers, store: Arc<EventStore>) -> Providers {
  Providers {
    store: Some(store),
    ..parent.clone()
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ProviderError {
  #[error("Missing AccountsProvider")]
  Accounts,
  #[error("Missing ActionsProvider")]
  Actions,
  #[error("Missing EventStoreProvider")]
  EventStore,
}
