use std::{collections::HashMap, sync::Arc};

use parking_lot::Mutex;
use serde_json::Value;

use super::{
  Account, AccountError, AccountServices, AccountType, AndroidNativeAccount, BaseAccount,
  ExtensionAccount, NostrConnectAccount, PasswordAccount, PrivateKeyAccount, ProxySigner,
  ReadonlyAccount, SerializedAccount,
};
use crate::rx::{BehaviorSubject, ObservableExt, Observer, Rx};

mod private {
  pub trait Sealed {}
  impl Sealed for str {}
  impl Sealed for String {}
  impl<S: ?Sized, K> Sealed for super::Account<S, K> {}
}

pub trait AccountSelector: private::Sealed {
  fn matches(&self, account: &BaseAccount) -> bool;
}

impl AccountSelector for str {
  fn matches(&self, account: &BaseAccount) -> bool {
    self == account.id()
  }
}

impl AccountSelector for String {
  fn matches(&self, account: &BaseAccount) -> bool {
    self.as_str() == account.id()
  }
}

impl<S: ?Sized, K> AccountSelector for Account<S, K> {
  fn matches(&self, account: &BaseAccount) -> bool {
    self == account
  }
}

struct State {
  types: HashMap<&'static str, AccountType>,
  services: AccountServices,
  accounts: Vec<BaseAccount>,
  active: Option<BaseAccount>,
  persist_plaintext_keys: bool,
  disable_queue: Option<bool>,
  accounts_dirty: bool,
  active_dirty: bool,
  publishing_accounts: bool,
  publishing_active: bool,
}

impl State {
  fn find(&self, selector: &(impl AccountSelector + ?Sized)) -> Option<BaseAccount> {
    self.accounts.iter().find(|a| selector.matches(a)).cloned()
  }

  fn configure(&self, account: &BaseAccount) {
    if let Some(disabled) = self.disable_queue {
      account.set_disable_queue(disabled);
    }
  }
}

#[derive(Clone)]
pub struct AccountManager {
  shared: Arc<Mutex<State>>,
  accounts: BehaviorSubject<Vec<BaseAccount>>,
  active: BehaviorSubject<Option<BaseAccount>>,
}

impl Default for AccountManager {
  fn default() -> Self {
    Self::new()
  }
}

impl AccountManager {
  pub fn new() -> Self {
    Self::with_services(AccountServices::default())
  }

  pub fn with_services(services: AccountServices) -> Self {
    Self {
      shared: Arc::new(Mutex::new(State {
        types: HashMap::new(),
        services,
        accounts: Vec::new(),
        active: None,
        persist_plaintext_keys: true,
        disable_queue: None,
        accounts_dirty: false,
        active_dirty: false,
        publishing_accounts: false,
        publishing_active: false,
      })),
      accounts: BehaviorSubject::shared(Vec::new()),
      active: BehaviorSubject::shared(None),
    }
  }

  // Never run observers inside the state lock. Serialize each subject
  // independently so an accounts callback can synchronously select an
  // account while concurrent changes to the same subject stay ordered.
  fn change<T>(&self, update: impl FnOnce(&mut State) -> T) -> T {
    let mut state = self.shared.lock();
    let result = update(&mut state);
    loop {
      if !state.publishing_accounts && std::mem::take(&mut state.accounts_dirty) {
        state.publishing_accounts = true;
        let accounts = state.accounts.clone();
        drop(state);
        let _ = self.accounts.clone().on_next(accounts);
        state = self.shared.lock();
        state.publishing_accounts = false;
      } else if !state.publishing_active && std::mem::take(&mut state.active_dirty) {
        state.publishing_active = true;
        let active = state.active.clone();
        drop(state);
        let _ = self.active.clone().on_next(active);
        state = self.shared.lock();
        state.publishing_active = false;
      } else {
        return result;
      }
    }
  }

  pub fn accounts(&self) -> Vec<BaseAccount> {
    self.shared.lock().accounts.clone()
  }

  pub fn accounts_stream(&self) -> Rx<Vec<BaseAccount>> {
    self.accounts.clone().into_cloneable_boxed()
  }

  pub fn active(&self) -> Option<BaseAccount> {
    self.shared.lock().active.clone()
  }

  pub fn get_active(&self) -> Option<BaseAccount> {
    self.active()
  }

  pub fn active_stream(&self) -> Rx<Option<BaseAccount>> {
    self.active.clone().into_cloneable_boxed()
  }

  pub fn signer(&self) -> ProxySigner {
    // A reentrant change is visible before its queued notification. Retain
    // only the active replay after the manager and inactive credentials drop.
    let manager = Arc::downgrade(&self.shared);
    let active = self.active.clone();
    ProxySigner::from_lookup(move || {
      let current = match manager.upgrade() {
        Some(state) => state.lock().active.clone(),
        None => active.value(),
      };
      current.map(|account| Arc::new(account) as _)
    })
  }

  pub fn register_type(&self, kind: AccountType) -> Result<(), AccountError> {
    if kind.name.is_empty() {
      return Err(AccountError::MissingType);
    }
    let mut state = self.shared.lock();
    if state.types.contains_key(kind.name) {
      return Err(AccountError::DuplicateType);
    }
    state.types.insert(kind.name, kind);
    Ok(())
  }

  pub fn types(&self) -> HashMap<&'static str, AccountType> {
    self.shared.lock().types.clone()
  }

  pub fn unregister_type(&self, name: &str) -> bool {
    self.shared.lock().types.remove(name).is_some()
  }

  pub fn get_account(&self, selector: &(impl AccountSelector + ?Sized)) -> Option<BaseAccount> {
    self.shared.lock().find(selector)
  }

  pub fn get_account_for_pubkey(&self, pubkey: &str) -> Option<BaseAccount> {
    self
      .shared
      .lock()
      .accounts
      .iter()
      .find(|a| a.pubkey() == pubkey)
      .cloned()
  }

  pub fn get_accounts_for_pubkey(&self, pubkey: &str) -> Vec<BaseAccount> {
    self
      .shared
      .lock()
      .accounts
      .iter()
      .filter(|a| a.pubkey() == pubkey)
      .cloned()
      .collect()
  }

  pub fn set_disable_queue(&self, disabled: Option<bool>) {
    self.shared.lock().disable_queue = disabled;
  }

  pub fn disable_queue(&self) -> Option<bool> {
    self.shared.lock().disable_queue
  }

  pub fn set_persist_plaintext_keys(&self, enabled: bool) {
    self.shared.lock().persist_plaintext_keys = enabled;
  }

  pub fn persist_plaintext_keys(&self) -> bool {
    self.shared.lock().persist_plaintext_keys
  }

  pub fn add_account(&self, account: impl Into<BaseAccount>) -> bool {
    let account = account.into();
    // Keep an incoming host signer alive until the mutex is released, even
    // when an existing ID wins and the incoming handle is immediately dropped.
    self.change(|state| {
      if state.find(account.id()).is_some() {
        return false;
      }
      state.configure(&account);
      state.accounts.push(account.clone());
      state.accounts_dirty = true;
      true
    })
  }

  pub fn remove_account(&self, id: impl AsRef<str>) -> bool {
    let id = id.as_ref();
    // RxJS publishes the filtered list even for a missing ID. Membership
    // observers still see the previous active signer during this notification.
    let removed = self.change(|state| {
      state.accounts_dirty = true;
      state
        .accounts
        .iter()
        .position(|a| a.id() == id)
        .map(|index| state.accounts.remove(index))
    });
    self.change(|state| {
      if state.active.as_ref().is_some_and(|a| a.id() == id) {
        state.active = None;
        state.active_dirty = true;
      }
    });
    removed.is_some()
  }

  // Upstream publishes add then remove. Its active check compares against
  // the new ID, so replacing the active account with a new ID clears it.
  pub fn replace_account(
    &self,
    old: impl AsRef<str>,
    replacement: impl Into<BaseAccount>,
  ) -> Result<(), AccountError> {
    let replacement = replacement.into();
    self.add_account(&replacement);
    if self.active().is_some_and(|a| a.id() == replacement.id()) {
      self.set_active(&replacement)?;
    }
    self.remove_account(old);
    Ok(())
  }

  pub fn replace_account_preserving_active(
    &self,
    old: impl AsRef<str>,
    replacement: impl Into<BaseAccount>,
  ) {
    let old = old.as_ref();
    let replacement = replacement.into();
    let removed = self.change(|state| {
      let removed = state
        .accounts
        .iter()
        .position(|a| a.id() == old)
        .map(|index| state.accounts.remove(index));
      let new = if let Some(existing) = state.find(replacement.id()) {
        existing
      } else {
        state.configure(&replacement);
        state.accounts.push(replacement.clone());
        replacement.clone()
      };
      state.accounts_dirty = true;
      if state.active.as_ref().is_some_and(|a| a.id() == old) {
        state.active = Some(new);
        state.active_dirty = true;
      }
      removed
    });
    drop(removed);
  }

  pub fn set_active(&self, selector: &(impl AccountSelector + ?Sized)) -> Result<(), AccountError> {
    self.change(|state| {
      let account = state.find(selector).ok_or(AccountError::NotFound)?;
      if state.active.as_ref().is_none_or(|a| a.id() != account.id()) {
        state.active = Some(account);
        state.active_dirty = true;
      }
      Ok(())
    })
  }

  pub fn clear_active(&self) {
    self.change(|state| {
      state.active = None;
      state.active_dirty = true;
    });
  }

  pub fn set_account_metadata(
    &self,
    selector: &(impl AccountSelector + ?Sized),
    metadata: Value,
  ) -> Result<(), AccountError> {
    self
      .get_account(selector)
      .ok_or(AccountError::NotFound)?
      .set_metadata(Some(metadata));
    Ok(())
  }

  pub fn get_account_metadata(
    &self,
    selector: &(impl AccountSelector + ?Sized),
  ) -> Result<Option<Value>, AccountError> {
    Ok(
      self
        .get_account(selector)
        .ok_or(AccountError::NotFound)?
        .metadata(),
    )
  }

  pub fn clear_account_metadata(
    &self,
    selector: &(impl AccountSelector + ?Sized),
  ) -> Result<(), AccountError> {
    self
      .get_account(selector)
      .ok_or(AccountError::NotFound)?
      .set_metadata(None);
    Ok(())
  }

  pub fn to_json(&self, quiet: bool) -> Result<Vec<SerializedAccount>, AccountError> {
    let accounts = {
      let state = self.shared.lock();
      state
        .accounts
        .iter()
        .filter(|a| state.persist_plaintext_keys || !a.plaintext_key())
        .cloned()
        .collect::<Vec<_>>()
    };
    let mut records = Vec::with_capacity(accounts.len());
    for account in accounts {
      match account.to_json() {
        Ok(record) => records.push(record),
        Err(error) if !quiet => return Err(error),
        Err(_) => {}
      }
    }
    Ok(records)
  }

  pub fn from_json(&self, records: &[SerializedAccount], quiet: bool) -> Result<(), AccountError> {
    for record in records {
      let (kind, services, persist) = {
        let state = self.shared.lock();
        (
          state.types.get(record.account_type.as_str()).copied(),
          state.services.clone(),
          state.persist_plaintext_keys,
        )
      };
      if !persist && kind.is_some_and(|k| k.plaintext_key) {
        continue;
      }
      match kind
        .ok_or(AccountError::UnknownType)
        .and_then(|k| (k.restore)(record, &services))
      {
        Ok(account) => {
          self.add_account(account);
        }
        Err(error) if !quiet => return Err(error),
        Err(_) => {}
      }
    }
    Ok(())
  }

  pub fn deserialize(
    types: &[AccountType],
    record: &SerializedAccount,
  ) -> Result<BaseAccount, AccountError> {
    let kind = types
      .iter()
      .find(|kind| kind.name == record.account_type)
      .ok_or(AccountError::UnknownType)?;
    kind.from_json(record)
  }
}

pub fn register_common_account_types(manager: &AccountManager) -> Result<(), AccountError> {
  for kind in [
    ExtensionAccount::ACCOUNT_TYPE,
    PasswordAccount::ACCOUNT_TYPE,
    ReadonlyAccount::ACCOUNT_TYPE,
    PrivateKeyAccount::ACCOUNT_TYPE,
    NostrConnectAccount::ACCOUNT_TYPE,
  ] {
    manager.register_type(kind)?;
  }
  Ok(())
}

pub fn register_android_accounts(manager: &AccountManager) -> Result<(), AccountError> {
  register_common_account_types(manager)?;
  manager.register_type(AndroidNativeAccount::ACCOUNT_TYPE)
}
