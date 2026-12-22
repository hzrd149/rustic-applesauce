use super::{
  ClientMessage, Event, Filter, FilterInput, PublishAck, Relay, RelayAuthState, RelayClientFailure,
  RelayConnectionClosedError, RelayConnectionError, RelayConnectionEvent, RelayCountOptions,
  RelayCountResponse, RelayInformation, RelayMessage, RelayOperation, RelayPublishOptions,
  RelayPublishResponse, RelayReqMessage, RelayReqOptions, RelayRequestOptions, RelayStatus,
  RelaySubscriptionOptions, StreamError, SubscriptionEvent, TypedRelaySocket,
  information::http_url, next_subscription_id, state::Snapshot,
};
use crate::helpers::{CachedEvent, add_seen_relay, is_never_matching_filter};
use crate::rx::rx_rust::operators::creating::{defer::Defer, from_try_stream::FromTryStream};
use crate::rx::{self, ObservableExt, Rx, TokioScheduler};
use async_stream::stream;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use std::collections::BTreeMap;
use std::sync::Arc;

pub type RelayObservable<T, P> = Rx<T, RelayClientFailure<P>>;

impl<S: TypedRelaySocket> Relay<S> {
  fn cold<T: Send + 'static>(
    &self,
    operation: RelayOperation<T, S::ParentEvent>,
  ) -> RelayObservable<T, S::ParentEvent> {
    let url = self.url().to_owned();
    rx::try_cold(move || {
      let url = url.clone();
      // Attach hot filter inputs during subscribe(), before control returns
      // to their producer. The operation itself still owns the readiness gate.
      rx::primed(operation.activate()).map_err(move |error| error.at(url.clone()))
    })
  }

  fn observable<T: Clone + Send + 'static>(
    &self,
    operation: RelayOperation<T, S::ParentEvent>,
  ) -> RelayObservable<T, S::ParentEvent> {
    self.cold(operation).share().into_cloneable_boxed()
  }

  pub fn req_observable(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: impl Into<RelayReqOptions>,
  ) -> RelayObservable<RelayReqMessage, S::ParentEvent> {
    // The shared Rx source owns one wire ID across ref-count resets. Native
    // OperationSpec executions remain independent when run concurrently.
    let mut options = options.into();
    options.id.get_or_insert_with(next_subscription_id);
    let operation = self.req_with_options(filters, options);
    let url = self.url().to_owned();
    Defer::new(move || {
      let mut source = operation.activate();
      // OPEN is synchronous when the filters and relay are ready. Keep the
      // rest of this exact activation alive for a deferred EOSE and updates.
      let (open, queued) = match source.next().now_or_never().flatten() {
        Some(Ok(message)) => (Some(message), None),
        other => (None, other),
      };
      let url = url.clone();
      let events = futures_util::stream::iter(queued)
        .chain(source)
        .map_err(move |error| error.at(url.clone()));
      FromTryStream::new(events, TokioScheduler::current()).start_with(open)
    })
    .share()
    .into_cloneable_boxed()
  }

  pub fn request_observable(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: Option<RelayRequestOptions>,
  ) -> RelayObservable<Event, S::ParentEvent> {
    let mut options = options.unwrap_or_else(|| self.request_options());
    options.id.get_or_insert_with(next_subscription_id);
    self.observable(self.request_with_options(filters, options))
  }

  pub fn request_cached_observable(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: Option<RelayRequestOptions>,
  ) -> RelayObservable<CachedEvent, S::ParentEvent> {
    let url = self.url().to_owned();
    self
      .request_observable(filters, options)
      .map(move |event| {
        let mut cached = CachedEvent::from(event);
        add_seen_relay(&mut cached, &url);
        cached
      })
      .into_cloneable_boxed()
  }

  pub fn subscription_observable(
    &self,
    filters: impl Into<FilterInput<S>>,
    options: Option<RelaySubscriptionOptions>,
  ) -> RelayObservable<SubscriptionEvent, S::ParentEvent> {
    let mut options = options.unwrap_or_else(|| self.subscription_options());
    options.id.get_or_insert_with(next_subscription_id);
    self.observable(self.subscription_with_options(filters, options))
  }

  pub fn count_observable(
    &self,
    filters: impl Into<crate::helpers::FilterSet>,
    options: Option<RelayCountOptions>,
  ) -> RelayObservable<RelayCountResponse, S::ParentEvent> {
    let filters = Vec::from(filters.into());
    if filters.iter().all(is_never_matching_filter) {
      return rx::of(RelayCountResponse::default())
        .with_error_type()
        .into_cloneable_boxed();
    }
    let mut options = options.unwrap_or_else(|| self.count_options());
    options.id.get_or_insert_with(next_subscription_id);
    self.observable(self.count_with_options(filters, options))
  }

  fn acknowledgement(
    &self,
    source: RelayObservable<PublishAck, S::ParentEvent>,
  ) -> RelayObservable<RelayPublishResponse, S::ParentEvent> {
    let url = self.url().to_owned();
    source
      .map(move |ack| ack.from_relay(&url))
      .into_cloneable_boxed()
  }

  pub fn publish_observable(
    &self,
    event: Event,
    options: Option<RelayPublishOptions>,
  ) -> RelayObservable<RelayPublishResponse, S::ParentEvent> {
    let options = options.unwrap_or_else(|| self.publish_options());
    self.acknowledgement(self.observable(self.publish_with_options(event, options)))
  }

  pub fn event_observable(
    &self,
    event: Event,
  ) -> RelayObservable<RelayPublishResponse, S::ParentEvent> {
    self.acknowledgement(self.cold(self.event(event)))
  }

  pub fn auth_observable(
    &self,
    event: Event,
  ) -> RelayObservable<RelayPublishResponse, S::ParentEvent> {
    self.acknowledgement(self.observable(self.auth(event)))
  }

  pub fn multiplex_observable(
    &self,
    open: ClientMessage,
    close: Option<ClientMessage>,
    predicate: impl Fn(&RelayMessage) -> bool + Send + Sync + 'static,
  ) -> RelayObservable<RelayMessage, S::ParentEvent> {
    self.cold(self.multiplex(open, close, predicate))
  }

  fn watch<T: Clone + PartialEq + Send + 'static>(
    &self,
    read: impl Fn(&Snapshot) -> T + Send + Sync + 'static,
  ) -> Rx<T> {
    let runtime = self.runtime.clone();
    let read = Arc::new(read);
    rx::defer(move || {
      runtime.refresh();
      let read = read.clone();
      let state = runtime.state.clone();
      let values = runtime
        .status_changed
        .clone()
        .map(move |()| read(&state.borrow()))
        .distinct_until_changed()
        .into_cloneable_boxed();
      // Replays and state changes are synchronous. The passive transport
      // cursor and reconnect deadlines still need a poller while observed.
      if tokio::runtime::Handle::try_current().is_err() {
        return values;
      }
      let listener = runtime.clone();
      let passive = rx::cold(move || {
        listener
          .changes(|_| ())
          .filter_map(|()| std::future::ready(None))
      });
      values.merge(passive).into_cloneable_boxed()
    })
  }

  pub fn ready_observable(&self) -> Rx<bool> {
    self.watch(|s| s.status.ready)
  }

  pub fn status_observable(&self) -> Rx<RelayStatus> {
    self.watch(|s| s.status.clone())
  }

  pub fn connected_observable(&self) -> Rx<bool> {
    self.watch(|s| s.status.connected)
  }

  pub fn attempts_observable(&self) -> Rx<u32> {
    self.watch(|s| s.status.attempts)
  }

  pub fn error_observable(&self) -> Rx<Option<RelayConnectionError>> {
    self.watch(|s| s.error.clone())
  }

  pub fn challenge_observable(&self) -> Rx<Option<String>> {
    self
      .watch(|s| (s.challenge_revision, s.status.challenge.clone()))
      .map(|(_, challenge)| challenge)
      .into_cloneable_boxed()
  }

  pub fn authenticated_observable(&self) -> Rx<bool> {
    self.watch(|s| s.status.authenticated)
  }

  pub fn authenticated_for_observable(&self, keys: Vec<String>) -> Rx<bool> {
    self.watch(move |s| {
      keys
        .iter()
        .all(|key| s.status.authenticated_pubkeys.contains(key))
    })
  }

  pub fn authentications_observable(&self) -> Rx<BTreeMap<String, RelayAuthState>> {
    self.watch(|s| s.status.authentications.clone())
  }

  pub fn authenticated_as_observable(&self) -> Rx<Option<String>> {
    self.watch(|s| s.status.authenticated_as.clone())
  }

  pub fn authenticated_pubkeys_observable(&self) -> Rx<Vec<String>> {
    self.watch(|s| s.status.authenticated_pubkeys.clone())
  }

  pub fn authentication_observable(&self) -> Rx<Option<Event>> {
    self.watch(|s| s.latest.as_ref().map(|auth| auth.event.clone()))
  }

  pub fn authentication_response_observable(&self) -> Rx<Option<RelayPublishResponse>> {
    self.watch(|s| s.latest.as_ref().and_then(|auth| auth.response.clone()))
  }

  pub fn notices_observable(&self) -> Rx<Vec<String>> {
    // At limit one, two identical consecutive notices produce two equal
    // arrays, but each is an independent revision for subscribers.
    self
      .watch(|s| (s.notice_revision, s.notices.iter().cloned().collect()))
      .map(|(_, notices)| notices)
      .into_cloneable_boxed()
  }

  pub fn reqs_observable(&self) -> Rx<BTreeMap<String, Vec<Filter>>> {
    // Rebuild a record only for readers. A synchronous revision signal also
    // preserves a REQ followed by CLOSE within one executor turn.
    let runtime = self.runtime.clone();
    runtime
      .reqs_changed
      .clone()
      .map(move |()| runtime.state.borrow().reqs.clone())
      .into_cloneable_boxed()
  }

  pub fn last_message_at_observable(&self) -> Rx<u64> {
    self.watch(|s| s.status.last_message_at)
  }

  pub fn message_observable(&self) -> Rx<RelayMessage, StreamError> {
    let relay = self.clone();
    rx::try_cold(move || relay.passive_messages())
  }

  pub fn notice_observable(&self) -> Rx<String, StreamError> {
    let relay = self.clone();
    rx::try_cold(move || {
      relay.passive_messages().try_filter_map(|message| async {
        Ok(match message {
          RelayMessage::Notice(notice) => Some(notice),
          _ => None,
        })
      })
    })
  }

  fn lifecycle<T: Send + 'static>(
    &self,
    select: fn(RelayConnectionEvent) -> Option<T>,
  ) -> Rx<T, StreamError> {
    let relay = self.clone();
    rx::try_cold(move || {
      relay
        .connection_events()
        .try_filter_map(move |message| std::future::ready(Ok(select(message))))
    })
  }

  pub fn open_observable(&self) -> Rx<(), StreamError> {
    self.lifecycle(|message| matches!(message, RelayConnectionEvent::Open).then_some(()))
  }

  pub fn closing_observable(&self) -> Rx<(), StreamError> {
    self.lifecycle(|message| matches!(message, RelayConnectionEvent::Closing).then_some(()))
  }

  pub fn close_observable(&self) -> Rx<RelayConnectionClosedError, StreamError> {
    self.lifecycle(|message| match message {
      RelayConnectionEvent::Close(close) => Some(close),
      _ => None,
    })
  }

  pub fn information_observable(&self) -> Rx<Option<RelayInformation>> {
    let relay = self.clone();
    rx::cold(move || {
      let relay = relay.clone();
      futures_util::stream::once(async move { relay.get_information().await })
    })
  }

  pub fn supported_observable(&self) -> Rx<Option<Vec<u64>>> {
    let relay = self.clone();
    self
      .information_observable()
      .map(move |_| relay.supported())
      .into_cloneable_boxed()
  }

  pub fn limitations_observable(&self) -> Rx<Option<RelayInformation>> {
    self
      .information_observable()
      .map(|info| info?.get("limitation").cloned())
      .into_cloneable_boxed()
  }

  pub fn icon_observable(&self) -> Rx<Option<String>> {
    let url = self.url().to_owned();
    self
      .information_observable()
      .map(move |info| {
        let icon = info.as_ref()?.get("icon")?.as_str()?;
        (!icon.is_empty()).then(|| icon.to_owned())
      })
      .map(move |icon| {
        icon.or_else(|| {
          http_url(&url)?
            .join("/favicon.ico")
            .ok()
            .map(|icon| icon.to_string())
        })
      })
      .into_cloneable_boxed()
  }

  pub fn name_observable(&self) -> Rx<String> {
    let relay = self.clone();
    rx::cold(move || {
      let relay = relay.clone();
      stream! {
        let url = relay.url();
        let fallback = url.strip_prefix("wss://").or_else(|| url.strip_prefix("ws://")).unwrap_or(url).trim_end_matches('/');
        yield fallback.to_owned();
        if let Some(info) = relay.get_information().await
          && let Some(name) = info.get("name").and_then(|name|name.as_str()).map(str::trim)
          && !name.is_empty() && name != fallback
        {
          yield name.to_owned();
        }
      }
    })
  }
}
