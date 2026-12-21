use super::{
  ConversationIndexEntry, ConversationIndexStore, MemoryConversationIndexStore, MessageAuthRequest,
  MessageAuthentication, MessageAuthenticationResult, MessageAuthenticationStatus, MessageError,
  MessagePool, observe, record_conversation_message, until_cancelled,
};
use crate::Event;
use crate::factory::Emoji;
use crate::relay::protocol::RelayAuthOptions;
use crate::rx::{ObservableExt, Observer, Rx, Subject, Subscription, Termination};
use crate::signers::Signer;
use indexmap::IndexMap;
use parking_lot::{Mutex, RwLock};
use std::sync::Arc;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(super) struct ClientAuth {
  pub options: RelayAuthOptions,
  publishing: MessageAuthentication,
  receiving: MessageAuthentication,
}
impl ClientAuth {
  pub fn new(
    pool: Arc<dyn MessagePool>,
    owner: String,
    signer: Option<Arc<dyn Signer>>,
    options: RelayAuthOptions,
    receiving: MessageAuthentication,
  ) -> Self {
    let publishing = MessageAuthentication::new(pool, owner, signer, false);
    let options = publishing.configure(options);
    Self {
      options,
      publishing,
      receiving,
    }
  }
  pub fn requests(&self, closed: CancellationToken) -> Rx<Vec<MessageAuthRequest>> {
    let source = self
      .publishing
      .requests()
      .combine_latest(self.receiving.requests())
      .map(|(out, inc)| {
        out
          .into_iter()
          .chain(inc)
          .map(|request| (request.url.clone(), request))
          .collect::<IndexMap<_, _>>()
          .into_values()
          .collect()
      })
      .into_cloneable_boxed();
    until_cancelled(source, closed)
  }
  pub async fn authenticate(&self, url: &str) -> Result<(), MessageError> {
    if self.receiving.has_request(url) {
      self.receiving.authenticate(url).await
    } else {
      self.publishing.authenticate(url).await
    }
  }
  pub async fn authenticate_all(
    &self,
    signal: CancellationToken,
  ) -> Result<Vec<MessageAuthenticationResult>, MessageError> {
    let urls = self
      .publishing
      .current_requests()
      .into_iter()
      .chain(self.receiving.current_requests())
      .map(|r| r.url)
      .collect::<indexmap::IndexSet<_>>();
    let mut results = Vec::with_capacity(urls.len());
    for url in urls {
      let status = if !self.publishing.has_request(&url) && !self.receiving.has_request(&url) {
        MessageAuthenticationStatus::Skipped
      } else {
        tokio::select! {
          biased;
          _=signal.cancelled()=>return Err(MessageError::Cancelled),
          response=self.authenticate(&url)=>match response{
            Ok(())=>MessageAuthenticationStatus::Authenticated,
            Err(error)=>MessageAuthenticationStatus::Failed(error),
          }
        }
      };
      results.push(MessageAuthenticationResult { url, status });
    }
    Ok(results)
  }
  pub fn clear(&self) {
    self.publishing.clear();
  }
}

#[derive(Clone, Default)]
pub(super) struct ClientEmojis(Arc<RwLock<Vec<Emoji>>>);
impl ClientEmojis {
  pub fn observe(&self, emojis: Rx<Vec<Emoji>>) -> Subscription {
    let current = self.0.clone();
    emojis.subscribe_with_callback(
      move |value| {
        *current.write() = value;
      },
      drop,
    )
  }
  pub fn current(&self) -> Vec<Emoji> {
    self.0.read().clone()
  }
}

pub(super) struct ClientIndex {
  pub store: Arc<dyn ConversationIndexStore>,
  queue: Mutex<()>,
  error: watch::Sender<Option<MessageError>>,
  changes: Subject<(ConversationIndexEntry, Event, bool)>,
}
impl ClientIndex {
  pub fn new(store: Option<Arc<dyn ConversationIndexStore>>) -> Self {
    Self {
      store: store.unwrap_or_else(|| Arc::new(MemoryConversationIndexStore::new())),
      queue: Mutex::new(()),
      error: watch::channel(None).0,
      changes: Subject::shared(),
    }
  }
  pub fn errors(&self) -> Rx<Option<MessageError>> {
    observe(&self.error)
  }
  pub fn changes(&self, inserts: bool) -> Rx<(ConversationIndexEntry, Event)> {
    self
      .changes
      .clone()
      .filter_map(move |(entry, event, new)| (inserts == new).then_some((entry, event)))
      .into_cloneable_boxed()
  }
  pub fn record(&self, id: &str, event: &Event) -> Result<(), MessageError> {
    let result = {
      // A late cache page must not overwrite a newer live message.
      let _write = self.queue.lock();
      let result = record_conversation_message(self.store.as_ref(), id, event);
      self.error.send_replace(result.clone().err());
      result
    }?;
    if let Some((entry, inserted)) = result {
      let _ = self
        .changes
        .clone()
        .on_next((entry, event.clone(), inserted));
    }
    Ok(())
  }
  pub fn dispose(&self) {
    self.changes.clone().on_termination(Termination::Completed);
  }
}
