use super::*;
use crate::{
  extra::messages::{
    cache_events,
    legacy::{advertised, direct_message_relays, sync_relays},
    until_cancelled,
  },
  helpers::{merge_relay_sets, unix_now},
  loaders::{
    SyncLoadRequest, SyncLoaderOptions, SyncLoaderStatus, SyncReceiveFilter, create_sync_loader,
  },
};
use tokio_util::sync::CancellationToken;

pub(super) fn authentication(
  options: &GiftWrapReceiverOptions,
  errors: &Subject<GiftWrapReceiverError>,
) -> (MessageAuthentication, RelayAuthOptions) {
  let tracker = MessageAuthentication::new(
    options.pool.clone(),
    options.pubkey.clone(),
    options.signer.clone(),
    true,
  );
  let mut auth = options.auth_options.clone();
  if options.auto_auth {
    let original = auth.on_auth_required.take();
    let tracker = tracker.clone();
    let errors = errors.clone();
    auth.on_auth_required = Some(Arc::new(move |ctx| {
      let tracker = tracker.clone();
      let mut errors = errors.clone();
      let original = original.clone();
      Box::pin(async move {
        if let Some(handler) = original {
          handler(ctx.clone()).await?;
        }
        if let Err(error) = tracker.authenticate(&ctx.url).await {
          let _ = errors.on_next(GiftWrapReceiverError {
            operation: GiftWrapOperation::Read,
            error,
            event_id: None,
            failure: None,
          });
        }
        Ok(())
      })
    }));
  }
  let configured = tracker.configure(auth);
  (tracker, configured)
}

fn normalized(source: Rx<Vec<String>>) -> Rx<Vec<String>> {
  let updates = source
    .map(|urls| {
      let mut urls = merge_relay_sets(urls);
      urls.sort_unstable();
      urls
    })
    .distinct_until_changed()
    .into_cloneable_boxed();
  rx::share_replay(updates, 1, true)
}

pub(super) fn routes(options: &GiftWrapReceiverOptions) -> (Rx<Vec<String>>, Rx<Vec<String>>) {
  let selected = options
    .relay_stream
    .clone()
    .or_else(|| options.relays.clone().map(rx::of))
    .unwrap_or_else(|| {
      let fallback = options
        .fallback_stream
        .clone()
        .unwrap_or_else(|| rx::of(options.fallback_relays.clone()));
      advertised(
        &options.event_store,
        &options.pubkey,
        10050,
        direct_message_relays,
      )
      .start_with([None])
      .combine_latest(fallback)
      .map(|(urls, fallback)| urls.filter(|urls| !urls.is_empty()).unwrap_or(fallback))
      .into_cloneable_boxed()
    });
  let selected = normalized(selected);
  let extras = options
    .extra_stream
    .clone()
    .unwrap_or_else(|| rx::of(options.extra_relays.clone()));
  let extras = rx::with_immediate_value_or_default(
    extras.default_if_empty(vec![]).into_cloneable_boxed(),
    vec![],
  );
  let read = selected
    .clone()
    .combine_latest(extras)
    .map(|(mut urls, extra)| {
      urls.extend(extra);
      urls
    })
    .into_cloneable_boxed();
  (selected, normalized(read))
}

impl Inbox {
  fn collect(
    self: &Arc<Self>,
    source: Rx<Event, MessageError>,
    operation: GiftWrapOperation,
  ) -> Rx<()> {
    let store = self.options.event_store.clone();
    let core = self.clone();
    source
      .map(move |event| {
        store.add(event);
      })
      .catch(move |error| {
        core.report(operation, error, None);
        rx::empty()
      })
      .into_cloneable_boxed()
  }

  fn hydrate<T: Send + 'static>(
    self: &Arc<Self>,
    filter: Filter,
    generation: CancellationToken,
    signal: CancellationToken,
  ) -> Rx<T, MessageError> {
    let Some(cache) = &self.options.cache_request else {
      return rx::empty().with_error_type().into_cloneable_boxed();
    };
    // Guard each notification before the state change, including synchronous
    // callbacks that arrive while the subscription is being torn down.
    let events = cache_events(cache, vec![filter], self.options.timeout);
    self
      .collect(
        until_cancelled(until_cancelled(events, generation), signal),
        GiftWrapOperation::Cache,
      )
      .filter_map(|_| None)
      .with_error_type()
      .into_cloneable_boxed()
  }

  fn live(self: &Arc<Self>, generation: CancellationToken) -> Rx<GiftWrapReadResult, MessageError> {
    let core = self.clone();
    let filter = Filter {
      since: Some(unix_now().saturating_sub(self.options.history_span)),
      ..self.options.filter.clone()
    };
    rx::combine_latest_by_value(self.read_relays.clone(), move |url| {
      let source = core.options.pool.read_with_auth(
        vec![url],
        vec![filter.clone()],
        true,
        core.auth_options.clone(),
      );
      core.collect(
        until_cancelled(source, generation.clone()),
        GiftWrapOperation::Read,
      )
    })
    .filter_map(|_| None)
    .with_error_type()
    .into_cloneable_boxed()
  }

  pub(super) fn watch(
    self: &Arc<Self>,
    receive: Rx<GiftWrapReadResult, MessageError>,
  ) -> Rx<GiftWrapReadResult, MessageError> {
    let core = self.clone();
    rx::defer(move || {
      let generation = match core.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      let hydrate = core.hydrate(
        core.options.filter.clone(),
        generation.clone(),
        core.control.destroyed.clone(),
      );
      let source = receive
        .clone()
        .merge(hydrate)
        .merge(core.live(generation.clone()))
        .into_cloneable_boxed();
      until_cancelled(source, generation)
    })
    .share()
    .into_cloneable_boxed()
  }
}

impl GiftWrapReceiver {
  pub fn sync(&self, options: GiftWrapHistoryOptions) -> Rx<SyncLoaderStatus, MessageError> {
    let core = self.core().clone();
    rx::defer(move || {
      let generation = match core.control.context() {
        Ok(token) => token,
        Err(error) => return rx::throw_error(error),
      };
      if options.signal.is_cancelled() {
        return rx::throw_error(MessageError::Cancelled);
      }
      let filter = Filter {
        since: Some(options.since.unwrap_or(0)),
        until: options.until,
        ..core.options.filter.clone()
      };
      let relays = sync_relays(
        core.read_relays.clone(),
        options.follow_relays,
        core.options.timeout,
      );
      let mut request = SyncLoadRequest::new(relays, filter.clone());
      request.method_options.auth = core.auth_options.clone();
      request.method_options.receive_filter = Some(SyncReceiveFilter::Sync);
      let store = &core.options.event_store;
      let sync = create_sync_loader(SyncLoaderOptions::new(
        core.options.pool.clone().sync_methods(store),
        store.clone(),
      ));
      // The status projection in SyncLoader also subscribes to the event projection.
      let statuses = sync
        .load(request)
        .status
        .map_err(MessageError::from)
        .into_cloneable_boxed();
      let guarded = until_cancelled(
        until_cancelled(statuses, generation.clone()),
        options.signal.clone(),
      );
      core
        .hydrate(filter, generation, options.signal.clone())
        .concat(guarded)
        .into_cloneable_boxed()
    })
  }
  pub async fn load_history(
    &self,
    mut options: GiftWrapHistoryOptions,
  ) -> Result<SyncLoaderStatus, MessageError> {
    options.follow_relays = false;
    rx::last_value_from(self.sync(options))
      .await
      .map_err(MessageError::from)
  }
}
