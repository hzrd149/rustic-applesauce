use super::{Inner, NutWallet, NutWalletOperation};
use crate::{
  helpers::{
    is_encrypted_content_from_cache, mark_encrypted_content_from_cache, restore_encrypted_content,
    save_encrypted_content,
  },
  rx::ObservableExt,
  wallet::{
    WALLET_KIND, WALLET_TOKEN_KIND, WalletError, WalletLoaderStatus, WalletResult,
    actions::{UnlockWalletOptions, unlock_wallet},
    load_wallet_events, lock_history_content, lock_token_content, lock_wallet, models,
  },
};
use std::sync::{Arc, Weak, atomic::Ordering};
use tokio::{sync::Notify, task::JoinHandle};

type Subscription = Box<dyn Send>;

pub(super) struct Session {
  loader: Option<Subscription>,
  auto_unlock: Option<Subscription>,
  backup: Arc<Notify>,
  tasks: [JoinHandle<()>; 2],
}
impl Drop for Session {
  fn drop(&mut self) {
    for task in &self.tasks {
      task.abort();
    }
  }
}
fn worker(
  wallet: Weak<Inner>,
  notify: Arc<Notify>,
  operation: NutWalletOperation,
) -> JoinHandle<()> {
  tokio::spawn(async move {
    loop {
      notify.notified().await;
      let Some(inner) = wallet.upgrade() else {
        break;
      };
      let wallet = NutWallet::from_inner(inner);
      if operation == NutWalletOperation::Sync {
        let _ = wallet.track(operation, wallet.sync(true)).await;
      } else if wallet.inner.auto_unlock.load(Ordering::Acquire) && wallet.unlock().await.is_err() {
        wallet.log("automatic wallet unlock failed");
      }
    }
  })
}
impl NutWallet {
  pub async fn start(&self) {
    let backup = Arc::new(Notify::new());
    let unlock = Arc::new(Notify::new());
    let weak = Arc::downgrade(&self.inner);
    {
      let mut current = self.session.lock();
      if current.is_some() {
        return;
      }
      *current = Some(Session {
        loader: None,
        auto_unlock: None,
        backup: backup.clone(),
        tasks: [
          worker(weak.clone(), backup.clone(), NutWalletOperation::Sync),
          worker(weak.clone(), unlock.clone(), NutWalletOperation::Unlock),
        ],
      });
    }
    self.change(|state| {
      state.started = true;
      state.loaded = false;
    });
    self.subscribe_loader(&backup);
    // Only keep the newest request for each background operation. Decryption
    // and publication must happen outside the event-store notification stack.
    let watch = self
      .wallet()
      .combine_latest(self.tokens())
      .combine_latest(self.history())
      .subscribe_with_callback(
        move |((wallet, tokens), history)| {
          if let Some(inner) = weak.upgrade()
            && inner.auto_unlock.load(Ordering::Acquire)
            && inner.unlocking.try_lock().is_ok()
            && let Some(wallet) = wallet
            && (!wallet.unlocked()
              || tokens.iter().flatten().any(|token| !token.unlocked())
              || history.iter().flatten().any(|entry| !entry.unlocked()))
          {
            unlock.notify_one();
          }
        },
        drop,
      );
    if let Some(current) = self
      .session
      .lock()
      .as_mut()
      .filter(|s| Arc::ptr_eq(&s.backup, &backup))
    {
      current.auto_unlock = Some(Box::new(watch));
    }
    self.refresh_couch().await;
  }
  pub fn stop(&self) {
    let session = self.session.lock().take();
    drop(session);
    self.change(|state| {
      state.started = false;
      state.loaded = false;
      state.loading = false;
      state.syncing = false;
    });
    self.inner.wallets.clear();
    self.inner.mints.lock().clear();
  }
  pub fn dispose(&self) {
    self.stop();
  }
  pub async fn resync(&self) {
    let state = self
      .session
      .lock()
      .as_mut()
      .map(|session| (session.loader.take(), session.backup.clone()));
    if let Some((old, backup)) = state {
      drop(old);
      self.change(|state| state.loaded = false);
      self.subscribe_loader(&backup);
    } else {
      self.start().await;
    }
  }
  fn subscribe_loader(&self, backup: &Arc<Notify>) {
    let mut options = (self.pool().load)(
      self.event_store().clone(),
      self.pubkey().into(),
      self.relays(),
    );
    options.use_delete_events = self.use_delete_events();
    options.logger = Some(self.inner.logger.clone());
    let weak = Arc::downgrade(&self.inner);
    let active = Arc::downgrade(&self.session);
    let signal = backup.clone();
    let loader = load_wallet_events(options).subscribe_with_callback(
      move |status| {
        // A synchronous relay source can stop or restart us before the
        // subscription is returned. Never apply its remaining notifications.
        if active.upgrade().is_some_and(|session| {
          session
            .lock()
            .as_ref()
            .is_some_and(|s| Arc::ptr_eq(&s.backup, &signal))
        }) && let Some(inner) = weak.upgrade()
        {
          NutWallet::from_inner(inner).apply_status(status, &signal);
        }
      },
      drop,
    );
    if let Some(session) = self
      .session
      .lock()
      .as_mut()
      .filter(|s| Arc::ptr_eq(&s.backup, backup))
    {
      session.loader = Some(Box::new(loader));
    }
  }
  fn apply_status(&self, status: WalletLoaderStatus, backup: &Notify) {
    self.change(|state| match status {
      WalletLoaderStatus::Relays { .. } => {}
      WalletLoaderStatus::Loading => state.loading = true,
      WalletLoaderStatus::Loaded => {
        state.loading = false;
        state.loaded = true;
        backup.notify_one();
      }
      WalletLoaderStatus::Syncing => state.syncing = true,
      WalletLoaderStatus::Synced { .. } => state.syncing = false,
      WalletLoaderStatus::NegentropySupport { support } => state.support = support,
      WalletLoaderStatus::Error { error } => state.error = Some(WalletError::Loader(error)),
    });
  }
  pub async fn refresh_couch(&self) {
    match self.couch().get_all().await {
      Ok(tokens) => self.change(|state| state.couch_tokens = tokens),
      Err(_) => self.log("could not read wallet couch"),
    }
  }
  pub async fn unlock(&self) -> WalletResult<()> {
    let Ok(_guard) = self.inner.unlocking.try_lock() else {
      return Ok(());
    };
    self
      .track(NutWalletOperation::Unlock, async {
        let cache = self.inner.decryption_cache.as_deref();
        let events = self.encrypted_events();
        if let Some(cache) = cache {
          for event in &events {
            let mut event = models::cached_event(self.event_store(), event.clone());
            if restore_encrypted_content(&mut event, cache).await.is_err() {
              self.log("wallet cache unavailable");
            }
          }
        }
        self
          .run(unlock_wallet(UnlockWalletOptions {
            tokens: true,
            history: true,
          }))
          .await?;
        if let Some(cache) = cache {
          for event in events {
            let mut event = models::cached_event(self.event_store(), event);
            if !is_encrypted_content_from_cache(&event) {
              match save_encrypted_content(&event, cache).await {
                Ok(true) => {
                  mark_encrypted_content_from_cache(&mut event);
                  self.event_store().update_cached_event(event);
                }
                Ok(false) => {}
                Err(_) => self.log("could not save wallet cache"),
              }
            }
          }
        }
        Ok(())
      })
      .await
  }
  pub async fn lock(&self) -> WalletResult<()> {
    let _guard = self.inner.unlocking.lock().await;
    self
      .track(NutWalletOperation::Lock, async {
        for event in self.encrypted_events() {
          let mut event = models::cached_event(self.event_store(), event);
          match event.kind {
            WALLET_KIND => lock_wallet(&mut event),
            WALLET_TOKEN_KIND => lock_token_content(&mut event),
            _ => lock_history_content(&mut event),
          }
        }
        Ok(())
      })
      .await
  }
}

#[cfg(test)]
#[tokio::test]
async fn a_background_signal_cannot_resurrect_a_dropped_wallet() {
  let signal = Arc::new(Notify::new());
  let task = worker(Weak::new(), signal.clone(), NutWalletOperation::Sync);
  signal.notify_one();
  task.await.unwrap();
}
