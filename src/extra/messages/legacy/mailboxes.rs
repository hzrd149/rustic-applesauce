use super::super::{MessageError, MessagePool, with_fallback};
use super::LegacyMailbox;
use crate::common::helpers::{ReadListTags, get_relays_from_list};
use crate::helpers::{get_inboxes, get_outboxes, merge_relay_sets};
use crate::loaders::{
  SyncLoadRequest, SyncLoaderOptions, SyncLoaderStatus, SyncReceiveFilter, create_sync_loader,
};
use crate::relay::protocol::RelayAuthOptions;
use crate::rx::{self, ObservableExt, Rx};
use crate::store::EventStore;
use crate::{Event, Filter};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub struct LegacyMessageHistoryOptions {
  pub signal: CancellationToken,
  pub follow_relays: Option<bool>,
  pub since: Option<u64>,
  pub until: Option<u64>,
  pub correspondent: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LegacyMessagesSyncStatus {
  pub error: Option<MessageError>,
  pub mailboxes: Vec<SyncLoaderStatus>,
  pub done: bool,
  pub loaded: usize,
}

#[derive(Clone)]
pub(super) struct Mailbox {
  pub(super) name: LegacyMailbox,
  pub(super) filter: Filter,
  pub(super) relays: Rx<Vec<String>>,
}

pub(crate) fn direct_message_relays(event: &Event) -> Vec<String> {
  get_relays_from_list(event, ReadListTags::Public)
}

pub(crate) fn advertised(
  store: &EventStore,
  user: &str,
  kind: u64,
  extract: fn(&Event) -> Vec<String>,
) -> Rx<Option<Vec<String>>> {
  store
    .replaceable(kind, user, None)
    .map(move |event| event.as_ref().map(extract))
    .distinct_until_changed()
    .into_cloneable_boxed()
}

fn routes(sources: Vec<Rx<Option<Vec<String>>>>, fallback: Rx<Vec<String>>) -> Rx<Vec<String>> {
  let updates = rx::combine_latest(sources)
    .combine_latest(fallback)
    .map(|(lists, fallback)| {
      let mut urls = merge_relay_sets(lists.into_iter().flatten().flatten());
      if urls.is_empty() {
        urls = merge_relay_sets(fallback);
      }
      urls.sort_unstable();
      urls
    })
    .distinct_until_changed()
    .into_cloneable_boxed();
  rx::share_replay(updates, 1, true)
}

pub(super) fn mailboxes(
  store: &EventStore,
  owner: &str,
  peer: Option<&str>,
  fallback: Rx<Vec<String>>,
) -> [Mailbox; 2] {
  let mut inboxes = vec![
    advertised(store, owner, 10002, get_inboxes),
    advertised(store, owner, 10050, direct_message_relays),
  ];
  let mut outboxes = vec![advertised(store, owner, 10002, get_outboxes)];
  let mut incoming = Filter {
    kinds: Some(vec![4]),
    ..Default::default()
  };
  incoming.tags.insert("#p".into(), vec![owner.into()]);
  let mut outgoing = Filter {
    kinds: Some(vec![4]),
    authors: Some(vec![owner.into()]),
    ..Default::default()
  };
  if let Some(peer) = peer {
    incoming.authors = Some(vec![peer.into()]);
    outgoing.tags.insert("#p".into(), vec![peer.into()]);
    inboxes.push(advertised(store, peer, 10002, get_outboxes));
    outboxes.push(advertised(store, peer, 10002, get_inboxes));
    outboxes.push(advertised(store, peer, 10050, direct_message_relays));
  }
  [
    Mailbox {
      name: LegacyMailbox::Incoming,
      filter: incoming,
      relays: routes(inboxes, fallback.clone()),
    },
    Mailbox {
      name: LegacyMailbox::Outgoing,
      filter: outgoing,
      relays: routes(outboxes, fallback),
    },
  ]
}

pub(super) fn history_filters(
  mailboxes: &[Mailbox],
  options: &LegacyMessageHistoryOptions,
) -> Vec<Filter> {
  mailboxes
    .iter()
    .map(|mailbox| Filter {
      since: Some(options.since.unwrap_or(0)),
      until: options.until,
      ..mailbox.filter.clone()
    })
    .collect()
}

pub(crate) fn sync_relays(
  relays: Rx<Vec<String>>,
  follow: bool,
  timeout: Duration,
) -> Rx<Vec<String>> {
  if follow {
    return relays;
  }
  let available = relays
    .filter(|urls| !urls.is_empty())
    .map(Some)
    .into_cloneable_boxed();
  with_fallback(available, vec![], timeout)
    .take(1)
    .into_cloneable_boxed()
}

pub(super) fn reconcile(
  mailboxes: &[Mailbox],
  filters: Vec<Filter>,
  follow: bool,
  store: &EventStore,
  pool: Arc<dyn MessagePool>,
  auth: &RelayAuthOptions,
  timeout: Duration,
) -> Rx<LegacyMessagesSyncStatus, MessageError> {
  let sync = create_sync_loader(SyncLoaderOptions::new(
    pool.sync_methods(store),
    store.clone(),
  ));
  let statuses = mailboxes.iter().zip(filters).map(|(mailbox, filter)| {
    let relays = sync_relays(mailbox.relays.clone(), follow, timeout);
    let mut request = SyncLoadRequest::new(relays, filter);
    request.method_options.auth = auth.clone();
    request.method_options.receive_filter = Some(SyncReceiveFilter::Sync);
    sync.load(request).status
  });
  rx::combine_latest(statuses)
    .map(|mailboxes| LegacyMessagesSyncStatus {
      done: mailboxes.iter().all(|status| status.done),
      loaded: mailboxes.iter().map(|status| status.loaded).sum(),
      mailboxes,
      error: None,
    })
    .map_err(MessageError::from)
    .into_cloneable_boxed()
}
