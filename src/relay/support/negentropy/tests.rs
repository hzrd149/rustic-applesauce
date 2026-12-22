use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use ::negentropy::NegentropyStorageBase;
use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};

use super::*;
use crate::relay::{
  protocol::RelayInformationCache,
  support::test_socket::{FakeSocket, Signal, item},
};
use crate::rx::DeliveryError;
use crate::store::{EventStore, SyncPair};
use crate::streams::{Capacity, SendError};

type Peer = Negentropy<'static, NegentropyStorageVector>;

fn pairs(numbers: impl IntoIterator<Item = u64>) -> Vec<SyncPair> {
  numbers
    .into_iter()
    .map(|n| SyncPair {
      id: item(n).id,
      created_at: n,
    })
    .collect()
}

fn peer(numbers: impl IntoIterator<Item = u64>) -> Peer {
  Negentropy::owned(build_storage_vector(&pairs(numbers)).unwrap(), 4096).unwrap()
}

fn answer(socket: &FakeSocket, server: &mut Peer, id: &str, message: &str) {
  let reply = server.reconcile(&hex::decode(message).unwrap()).unwrap();
  socket.message(RelayMessage::NegMsg {
    id: id.to_owned(),
    message: hex::encode(reply),
  });
}

fn fixed() -> NegentropyOptions {
  NegentropyOptions {
    id: Some("fixed".to_owned()),
    frame_size_limit: 4096,
    signal: None,
  }
}

async fn wait_for_frame(socket: &FakeSocket) {
  tokio::time::timeout(Duration::from_secs(3), async {
    while socket.empty() {
      tokio::task::yield_now().await
    }
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn inventories_use_filtered_pairs_and_fall_back_to_complete_events() {
  let store = EventStore::unverified();
  let events = vec![item(1), item(2)];
  for event in &events {
    store.add(event.clone()).unwrap();
  }
  let filter = Filter {
    since: Some(2),
    ..Default::default()
  };
  assert_eq!(load_sync_pairs(&store, &filter).await.unwrap(), pairs([2]));
  assert_eq!(load_sync_pairs(&events, &filter).await.unwrap(), pairs([2]));
  let storage = build_storage_from_filter(&store, &filter).await.unwrap();
  assert_eq!(storage.size().unwrap(), 1);
  assert_eq!(storage, build_storage_vector(&pairs([2])).unwrap());
  assert!(matches!(
    build_storage_vector(&pairs([2, 2])),
    Err(NegentropyProtocolError::DuplicateItem)
  ));
  assert_eq!(
    build_storage_vector(&pairs([3, 1, 2])).unwrap(),
    build_storage_vector(&pairs([1, 2, 3])).unwrap()
  );
  assert!(matches!(
    build_storage_vector(&pairs([u64::MAX])),
    Err(NegentropyProtocolError::InvalidTimestamp)
  ));
  let invalid = SyncPair {
    id: "00".into(),
    created_at: 0,
  };
  assert!(matches!(
    build_storage_vector(&[invalid]),
    Err(NegentropyProtocolError::InvalidId)
  ));
  let shared = SyncStore::from_shared(Arc::new(events));
  assert!(matches!(
    SyncInventory::from(shared),
    SyncInventory::Store(_)
  ));
}

#[tokio::test]
async fn negentropy_accepts_event_lists_as_prefiltered_snapshots_and_filters_live_stores() {
  let (socket, relay) = FakeSocket::new();
  let filter = Filter {
    since: Some(2),
    ..Default::default()
  };
  let events = vec![item(1), item(2)];
  let store = EventStore::unverified();
  for event in &events {
    store.add(event.clone()).unwrap();
  }
  let lists = SyncEventList::new(events.clone());
  for (input, expected) in [
    (SyncInventory::from(events), vec![item(1).id, item(2).id]),
    (SyncInventory::from(lists), vec![item(1).id, item(2).id]),
    (SyncInventory::from(store), vec![item(2).id]),
  ] {
    let mut rounds = relay.negentropy(input, filter.clone(), fixed()).activate();
    assert!(rounds.next().now_or_never().is_none());
    let (id, wire, initial) = socket.open().unwrap();
    assert_eq!(wire, filter);
    answer(&socket, &mut peer([]), &id, &initial);
    let difference = rounds.next().await.unwrap().unwrap();
    assert_eq!(difference.have, expected);
    assert!(difference.need.is_empty());
    assert!(rounds.next().await.is_none());
    socket.close(&id);
  }
}

#[tokio::test]
async fn inventory_failure_and_unrecognized_refusals_do_not_enter_an_auth_phase() {
  use crate::store::StoreError;
  struct Unavailable;
  #[async_trait]
  impl NegentropyReadStore for Unavailable {
    async fn get_by_filters(&self, _: &[Filter]) -> Result<Vec<crate::Event>, StoreError> {
      Err(StoreError::Disposed)
    }
  }
  assert!(matches!(
    build_storage_from_filter(&Unavailable, &Filter::default()).await,
    Err(NegentropyProtocolError::Store(StoreError::Disposed))
  ));
  let (socket, relay) = FakeSocket::new();
  let mut rounds = relay
    .negentropy(Unavailable, Filter::default(), fixed())
    .activate();
  assert!(matches!(
    rounds.next().await.unwrap(),
    Err(NegentropyError::Protocol(NegentropyProtocolError::Store(
      StoreError::Disposed
    )))
  ));
  assert!(socket.empty());

  let mut session = relay
    .sync(vec![], Filter::default(), RelaySyncOptions::default())
    .activate();
  assert!(session.next().now_or_never().is_none());
  let (id, _, _) = socket.open().unwrap();
  socket.message(RelayMessage::NegErr {
    id: id.clone(),
    message: "unsupported-v2: unavailable".into(),
  });
  let error = session.next().await.unwrap().unwrap_err();
  assert!(!error.is_terminal_auth());
  assert!(matches!(
    error, SyncError::Negentropy(NegentropyError::Refused(message))
    if message == "unsupported-v2: unavailable"
  ));
  socket.close(&id);
  assert!(socket.empty());
}

#[tokio::test]
async fn genuine_multi_round_negotiation_sends_before_emitting_and_proves_terminal_difference() {
  let (socket, relay) = FakeSocket::new();
  let filter = Filter {
    tags: HashMap::from([("&p".into(), vec!["a".into(), "b".into()])]),
    ..Default::default()
  };
  let spec = relay.negentropy(pairs(0..96), filter.clone(), fixed());
  let mut rounds = spec.activate();
  assert!(socket.empty());
  assert!(rounds.next().now_or_never().is_none());
  let (id, wire, mut request) = socket.open().unwrap();
  assert_eq!(id, "fixed");
  assert_eq!(wire.tags["#p"], ["a"]);
  assert_eq!(wire.tags["&p"], filter.tags["&p"]);
  socket.message(RelayMessage::NegMsg {
    id: "someone-else".into(),
    message: "invalid".into(),
  });
  socket.message(RelayMessage::Notice("hello".into()));
  let mut server = peer(48..144);
  let mut have = BTreeSet::new();
  let mut need = BTreeSet::new();
  let mut count = 0;
  // Full frame digests captured from both endpoints in applesauce-relay
  // 040025bb, using this same 0..96 vs 48..144 inventory and 4096-byte limit.
  let transcript = [
    (
      "ebe4a99c15cfaede55f8e10d1cbd4c21c6f7edcfb1f2d8cb89bf3d95ba11631c",
      "323499174a5bdd5e31ef4de02ad7d170cf829bce5405cc6cbc45bff33a758054",
    ),
    (
      "58d13c7602136e4868d2c9f4183432566a96702f0a1113113e19b02d521e750c",
      "68e276dcc7f4e399812404596d3153e5bb8a78faf0778c053c0d6c845a81f267",
    ),
  ];
  loop {
    use sha2::{Digest, Sha256};
    let bytes = hex::decode(&request).unwrap();
    let reply = server.reconcile(&bytes).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&bytes)), transcript[count].0);
    assert_eq!(hex::encode(Sha256::digest(&reply)), transcript[count].1);
    socket.message(RelayMessage::NegMsg {
      id: id.clone(),
      message: hex::encode(reply),
    });
    let next = rounds.next().await.unwrap().unwrap();
    have.extend(next.have);
    need.extend(next.need);
    match socket.take() {
      ClientMessage::NegMsg {
        id: target,
        message,
      } => {
        assert_eq!(target, id);
        request = message;
        count += 1;
      }
      ClientMessage::NegClose { id: target } => {
        assert_eq!(target, id);
        break;
      }
      unexpected => panic!("unexpected protocol frame {unexpected:?}"),
    }
  }
  assert_eq!(count + 1, transcript.len());
  assert!(rounds.next().await.is_none());
  assert!(socket.empty());
  assert_eq!(have, (0..48).map(|n| item(n).id).collect());
  assert_eq!(need, (96..144).map(|n| item(n).id).collect());
}

#[tokio::test]
async fn reconciliation_retains_typescript_wire_order_for_ids_with_unsorted_values() {
  // Captured from applesauce-relay 040025bb using timestamps beyond 32 bits.
  let local = [(4, 1 << 32), (3, 1 << 40), (8, (1 << 40) + 1)].map(|(n, created_at)| SyncPair {
    id: item(n).id,
    created_at,
  });
  let (socket, relay) = FakeSocket::new();
  let mut rounds = relay
    .negentropy(local.to_vec(), Filter::default(), fixed())
    .activate();
  assert!(rounds.next().now_or_never().is_none());
  let (id, _, open) = socket.open().unwrap();
  let ids = |values: &[u64]| values.iter().map(|&n| item(n).id).collect::<Vec<_>>();
  assert_eq!(open, format!("6100000203{}", ids(&[4, 3, 8]).concat()));
  socket.message(RelayMessage::NegMsg {
    id,
    message: format!("6100000204{}", ids(&[3, 9, 2, 6]).concat()),
  });
  let round = rounds.next().await.unwrap().unwrap();
  assert_eq!(round.have, ids(&[4, 8]));
  assert_eq!(round.need, ids(&[9, 2, 6]));
  assert!(rounds.next().await.is_none());
  socket.close("fixed");
}

#[tokio::test]
async fn overlapping_negentropy_observers_share_one_terminal_round_and_close_once() {
  let (socket, relay) = FakeSocket::new();
  let raw = negentropy_sync(
    build_storage_vector(&[]).unwrap(),
    &relay,
    Filter::default(),
    fixed(),
  );
  let high_level = relay.negentropy_observable(pairs([]), Filter::default(), fixed());
  for shared in [raw, high_level] {
    let mut a = rx::try_bounded(shared.clone(), Capacity::new(1).unwrap());
    let mut b = rx::try_bounded(shared, Capacity::new(1).unwrap());
    assert!(a.next().now_or_never().is_none());
    assert!(b.next().now_or_never().is_none());
    wait_for_frame(&socket).await;
    let (id, _, open) = socket.open().unwrap();
    answer(&socket, &mut peer([]), &id, &open);
    assert_eq!(a.next().await.unwrap().unwrap(), NegentropyRound::default());
    assert_eq!(b.next().await.unwrap().unwrap(), NegentropyRound::default());
    assert!(a.next().await.is_none() && b.next().await.is_none());
    socket.close("fixed");
    assert!(socket.empty());
  }
}

#[tokio::test]
async fn resubscribing_to_negentropy_restarts_under_the_original_id() {
  let (socket, relay) = FakeSocket::new();
  let exchange = relay.negentropy_observable(pairs([]), Filter::default(), Default::default());
  let mut opens = Vec::new();
  for _ in 0..2 {
    let mut rounds = rx::try_bounded(exchange.clone(), Capacity::new(1).unwrap());
    assert!(rounds.next().now_or_never().is_none());
    wait_for_frame(&socket).await;
    let (id, _, open) = socket.open().unwrap();
    answer(&socket, &mut peer([]), &id, &open);
    assert_eq!(
      rounds.next().await.unwrap().unwrap(),
      NegentropyRound::default()
    );
    assert!(rounds.next().await.is_none());
    socket.close(&id);
    opens.push((id, open));
  }
  assert_eq!(opens[0], opens[1]);
}

#[tokio::test]
async fn raw_negentropy_keeps_unknown_errors_and_reports_eof_without_a_terminal_round() {
  for premature in [false, true] {
    let (socket, relay) = FakeSocket::new();
    let source = negentropy_sync(
      build_storage_vector(&[]).unwrap(),
      &relay,
      Filter::default(),
      fixed(),
    );
    let mut rounds = rx::try_bounded(source, Capacity::new(1).unwrap());
    assert!(rounds.next().now_or_never().is_none());
    wait_for_frame(&socket).await;
    let (id, _, _) = socket.open().unwrap();
    let reason = if premature {
      socket.signal(Signal::End);
      "error: negotiation completed before terminal round"
    } else {
      socket.message(RelayMessage::NegErr {
        id,
        message: "mystery: refused".into(),
      });
      "mystery: refused"
    };
    let DeliveryError::Source(error) = rounds.next().await.unwrap().unwrap_err() else {
      panic!()
    };
    assert_eq!(error.reason(), Some(reason));
    assert_eq!(error.to_string(), reason);
    assert!(rounds.next().await.is_none());
    socket.close("fixed");
    assert!(socket.empty());
  }
}

#[tokio::test]
async fn cancellation_before_during_and_by_dropout_cleans_up_only_active_negotiations() {
  let (socket, relay) = FakeSocket::new();
  let token = CancellationToken::new();
  let store = EventStore::unverified();
  let spec = relay.negentropy(
    store,
    Filter::default(),
    NegentropyOptions {
      signal: Some(token.clone()),
      ..fixed()
    },
  );
  let mut first = spec.activate();
  assert!(first.next().now_or_never().is_none());
  socket.open().unwrap();
  drop(first);
  socket.close("fixed");
  let mut second = spec.activate();
  assert!(second.next().now_or_never().is_none());
  socket.open().unwrap();
  token.cancel();
  assert!(second.next().await.is_none());
  socket.close("fixed");
  assert!(spec.activate().next().await.is_none());
  assert!(socket.empty());
}

struct Info(bool);

#[async_trait]
impl RelayInformationCache for Info {
  async fn get(&self, _: &str) -> Result<Option<Value>, String> {
    Ok(Some(
      json!({"supported_nips":if self.0{vec![77]}else{vec![1]}}),
    ))
  }
  async fn set(&self, _: &str, _: &Value, _: Duration) -> Result<(), String> {
    panic!("cache should not write on a hit")
  }
}

#[tokio::test]
async fn negotiation_defers_inventory_and_support_checks_while_not_ready() {
  let (socket, relay) = FakeSocket::new();
  let unsupported = relay
    .with_url("wss://local.example/")
    .with_information_cache(Arc::new(Info(false)));
  unsupported.set_ready(false);
  let mut operation = unsupported
    .negentropy(pairs([]), Filter::default(), fixed())
    .activate();
  assert!(operation.next().now_or_never().is_none());
  unsupported.set_ready(true);
  assert!(matches!(
    operation.next().await.unwrap(),
    Err(NegentropyError::Unsupported)
  ));
  unsupported.set_ready(false);
  let mut cancelled = unsupported
    .negentropy(pairs([]), Filter::default(), fixed())
    .activate();
  assert!(cancelled.next().now_or_never().is_none());
  unsupported.close();
  assert!(matches!(
    cancelled.next().await.unwrap(),
    Err(NegentropyError::Relay(RelayClientError::Cancelled))
  ));
  assert!(socket.empty());
}

#[tokio::test]
async fn negative_nip11_and_invalid_negentropy_inputs_fail_before_sending() {
  let (socket, relay) = FakeSocket::new();
  let unsupported = relay
    .clone()
    .with_url("wss://local.example/")
    .with_information_cache(Arc::new(Info(false)));
  let error = unsupported
    .negentropy(pairs([]), Filter::default(), fixed())
    .activate()
    .next()
    .await
    .unwrap()
    .unwrap_err();
  assert!(error.reason().is_none());
  assert!(matches!(error, NegentropyError::Unsupported));
  let error = relay
    .negentropy(
      pairs([]),
      Filter::default(),
      NegentropyOptions {
        frame_size_limit: 99,
        ..fixed()
      },
    )
    .activate()
    .next()
    .await
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    error,
    NegentropyError::Protocol(NegentropyProtocolError::Protocol(_))
  ));
  assert!(socket.empty());
}

#[tokio::test]
async fn negentropy_distinguishes_wire_errors_refusals_admission_failures_and_lag() {
  for (message, reason) in [
    ("auth-required: sign", true),
    ("blocked: bye", true),
    ("other", true),
    ("zz", false),
    ("00", false),
    ("61ffffffffffffffff", false),
    ("61808080808080808000", false),
    ("6180", false),
    ("lag", false),
    ("fail", false),
  ] {
    let (socket, relay) = FakeSocket::new();
    let mut rounds = relay
      .negentropy(pairs(0..96), Filter::default(), fixed())
      .activate();
    assert!(rounds.next().now_or_never().is_none());
    let (id, _, open) = socket.open().unwrap();
    match message {
      "lag" => socket.signal(Signal::Lagged),
      "fail" => {
        *socket.fail.lock() = Some(SendError::NotOpen);
        answer(&socket, &mut peer(48..144), &id, &open);
      }
      _ if reason => socket.message(RelayMessage::NegErr {
        id,
        message: message.into(),
      }),
      _ => socket.message(RelayMessage::NegMsg {
        id,
        message: message.into(),
      }),
    }
    let error = rounds.next().await.unwrap().unwrap_err();
    assert_eq!(error.reason(), reason.then_some(message));
    match message {
      "auth-required: sign" => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::AuthRequired(_))
      )),
      "blocked: bye" => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::Closed(_))
      )),
      "other" => assert!(matches!(error, NegentropyError::Refused(_))),
      "lag" => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::Lagged { missed: 4 })
      )),
      "fail" => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::Admission(SendError::NotOpen))
      )),
      "zz" => assert!(matches!(
        error,
        NegentropyError::Protocol(NegentropyProtocolError::InvalidHex)
      )),
      "61ffffffffffffffff" => assert_eq!(error.to_string(), "varint too large"),
      "61808080808080808000" => assert_eq!(error.to_string(), "varint too long"),
      "6180" => assert_eq!(error.to_string(), "parse ends prematurely"),
      _ => assert!(matches!(
        error,
        NegentropyError::Protocol(NegentropyProtocolError::Protocol(_))
      )),
    }
    assert!(rounds.next().await.is_none());
    socket.close("fixed");
    assert!(socket.empty());
  }
}

use crate::relay::AuthRequirement;
use crate::store::{AsyncEventStore, EventStoreOptions};
use crate::streams::BoxStream;

const URL: &str = "wss://sync.example/";

fn options(direction: SyncDirection) -> RelaySyncOptions {
  RelaySyncOptions {
    relay: Some("WSS://Sync.example:443".into()),
    direction,
    ..Default::default()
  }
}

type Session = BoxStream<Result<SyncMessage<Signal>, SyncError<Signal>>>;

fn pending(session: &mut Session) {
  assert!(session.next().now_or_never().is_none());
}

fn start(
  store: impl Into<SyncStore>,
  filter: Filter,
  options: RelaySyncOptions,
  remote: impl IntoIterator<Item = u64>,
) -> (FakeSocket, Session) {
  let (socket, relay) = FakeSocket::new();
  let mut session = relay.sync(store, filter, options).activate().boxed();
  pending(&mut session);
  let (id, _, frame) = socket.open().unwrap();
  answer(&socket, &mut peer(remote), &id, &frame);
  (socket, session)
}

fn drain_close(socket: &FakeSocket) {
  assert!(matches!(socket.take(), ClientMessage::NegClose { .. }));
}
fn request_closed(socket: &FakeSocket, request: &str) {
  assert!(matches!(socket.take(),ClientMessage::Close{id} if id==request));
}

#[tokio::test]
async fn sync_concurrency_drains_in_settlement_order_and_reports_individual_failures() {
  let local: Vec<_> = (1..7).map(item).collect();
  let (socket, mut session) = start(local, Filter::default(), options(SyncDirection::Send), []);
  pending(&mut session);
  drain_close(&socket);
  assert!(socket.open().is_none());
  assert!(socket.req().is_none());
  let sent = (0..4).map(|_| socket.event().unwrap()).collect::<Vec<_>>();
  assert!(socket.event().is_none());
  assert!(socket.req().is_none());
  assert!(socket.open().is_none());
  let third = &sent[2];
  socket.ack(third, true, "saved");
  assert!(
    matches!(session.next().await.unwrap().unwrap(),SyncMessage::Sent{from,event,response} if event==*third && from==URL && response.accepted && response.message=="saved")
  );
  pending(&mut session);
  let fifth = socket.event().unwrap();
  assert!(socket.empty());
  socket.ack(&sent[0], false, "blocked");
  assert!(
    matches!(session.next().await.unwrap().unwrap(),SyncMessage::SendFailed{from,event,error:SyncSendError::Rejected(ack)} if from==URL && event==sent[0] && ack.message=="blocked" && !ack.accepted)
  );
  *socket.fail.lock() = Some(SendError::Stopped);
  assert!(matches!(
    session.next().await.unwrap().unwrap(),
    SyncMessage::SendFailed {
      error: SyncSendError::Publish(RelayClientError::Admission(SendError::Stopped)),
      ..
    }
  ));
  for event in [&sent[1], &sent[3], &fifth] {
    socket.ack(event, true, "");
    assert!(
      matches!(session.next().await.unwrap().unwrap(),SyncMessage::Sent{event:accepted,..} if accepted==*event)
    );
  }
  assert!(session.next().await.is_none());
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_interleaves_directions_and_refetches_local_events_only_after_promotion() {
  let store = EventStore::unverified();
  for n in 10..15 {
    store.add(item(n)).unwrap();
  }
  let mut opts = options(SyncDirection::Both);
  opts.concurrency = 2;
  let (socket, mut session) = start(store.clone(), Filter::default(), opts, [99, 14]);
  pending(&mut session);
  drain_close(&socket);
  let first = socket.event().unwrap();
  let (id, filter) = socket.req().unwrap();
  assert_eq!(filter.ids.unwrap(), [item(99).id]);
  assert_eq!(store.get_seen_relays(&item(14).id), [URL]);
  assert!(store.get_seen_relays(&first.id).is_empty());
  assert!(socket.empty());
  let mut remaining: BTreeSet<_> = (10..14)
    .map(|n| item(n).id)
    .filter(|id| *id != first.id)
    .collect();
  let removed = remaining.pop_first().unwrap();
  store.remove(&removed);
  socket.emit(&id, item(99));
  socket.eose(&id);
  assert!(
    matches!(session.next().await.unwrap().unwrap(),SyncMessage::Received{from,event} if event==item(99)&&from==URL)
  );
  assert_eq!(store.get_seen_relays(&item(99).id), [URL]);
  pending(&mut session);
  request_closed(&socket, &id);
  let second = socket.event().unwrap();
  assert!(remaining.remove(&second.id));
  for event in [first, second] {
    socket.ack(&event, true, "accepted");
    assert!(matches!(
      session.next().await.unwrap().unwrap(),
      SyncMessage::Sent { .. }
    ));
    assert_eq!(store.get_seen_relays(&event.id), [URL]);
  }
  pending(&mut session);
  let third = socket.event().unwrap();
  assert!(remaining.remove(&third.id));
  socket.ack(&third, true, "");
  assert!(session.next().await.unwrap().is_ok());
  assert!(session.next().await.is_none());
  assert!(remaining.is_empty() && socket.empty());
}

#[tokio::test]
async fn receive_requeries_only_missing_ids_after_progress_and_stops_on_empty_eose() {
  let (socket, mut session) = start(
    Vec::new(),
    Filter::default(),
    options(SyncDirection::Receive),
    300..305,
  );
  pending(&mut session);
  drain_close(&socket);
  assert!(socket.event().is_none());
  let (id, filter) = socket.req().unwrap();
  let originals = filter.ids.unwrap();
  assert_eq!(originals.len(), 5);
  socket.emit(&id, item(300));
  socket.emit(&id, item(300));
  socket.emit(&id, item(999));
  socket.emit(&id, item(302));
  socket.eose(&id);
  for n in [300, 302] {
    assert!(
      matches!(session.next().await.unwrap().unwrap(),SyncMessage::Received{event,..} if event==item(n))
    );
  }
  pending(&mut session);
  request_closed(&socket, &id);
  let (next, filter) = socket.req().unwrap();
  assert_ne!(id, next);
  let expected: Vec<_> = originals
    .into_iter()
    .filter(|id| *id != item(300).id && *id != item(302).id)
    .collect();
  assert_eq!(filter.ids.unwrap(), expected);
  socket.eose(&next);
  assert!(session.next().await.is_none());
  request_closed(&socket, &next);
  assert!(socket.empty());
}

#[tokio::test]
async fn receive_batch_size_and_filter_overrides_keep_the_current_ids_and_omit_limits() {
  let filter = Filter {
    kinds: Some(vec![1059]),
    ids: Some(vec!["foreign".into()]),
    limit: Some(10),
    tags: HashMap::from([("#p".into(), vec!["alice".into()])]),
    ..Default::default()
  };
  let fixed = Filter {
    authors: Some(vec!["bob".into()]),
    limit: Some(1),
    ..Default::default()
  };
  for (index, policy) in [
    Some(SyncReceiveFilter::Sync),
    Some(SyncReceiveFilter::Fields(fixed)),
    Some(SyncReceiveFilter::Custom(Arc::new(|source| Filter {
      tags: source.tags.clone(),
      ..Default::default()
    }))),
    None,
  ]
  .into_iter()
  .enumerate()
  {
    let mut opts = options(SyncDirection::Receive);
    opts.batch_size = 2;
    opts.receive_filter = policy;
    let (socket, mut session) = start(Vec::new(), filter.clone(), opts, 400..405);
    pending(&mut session);
    drain_close(&socket);
    let mut seen = BTreeSet::new();
    for size in [2, 2, 1] {
      let (id, mut received) = socket.req().unwrap();
      let ids = received.ids.take().unwrap();
      assert_eq!(ids.len(), size);
      seen.extend(ids);
      assert_eq!(received.limit, None);
      assert_eq!(received.kinds, (index == 0).then(|| vec![1059]));
      assert_eq!(
        received.authors,
        (index == 1).then(|| vec!["bob".to_owned()])
      );
      assert_eq!(received.tags.contains_key("#p"), index == 0 || index == 2);
      socket.eose(&id);
    }
    assert_eq!(seen, (400..405).map(|n| item(n).id).collect());
    assert!(session.next().await.is_none());
  }
  assert_eq!(RelaySyncOptions::default().batch_size, 500);
}

#[tokio::test]
async fn received_and_tag_supersets_are_checked_before_writing() {
  let store = EventStore::unverified();
  let mut opts = options(SyncDirection::Receive);
  opts.receive_filter = Some(SyncReceiveFilter::Fields(Filter {
    tags: HashMap::from([("&p".into(), vec!["alice".into(), "bob".into()])]),
    ..Default::default()
  }));
  let filter = Filter {
    tags: HashMap::from([("&t".into(), vec!["a".into(), "b".into()])]),
    ..Default::default()
  };
  let (socket, mut session) = start(store.clone(), filter, opts, [11, 12, 13]);
  pending(&mut session);
  drain_close(&socket);
  let (id, wire) = socket.req().unwrap();
  assert!(wire.tags.is_empty());
  socket.emit(&id, item(11));
  let mut event = item(12);
  event.tags = vec![vec!["t".into(), "a".into()], vec!["t".into(), "b".into()]];
  socket.emit(&id, event.clone());
  event.id = item(13).id;
  event.tags.extend([
    vec!["p".into(), "alice".into()],
    vec!["p".into(), "bob".into()],
  ]);
  socket.emit(&id, event.clone());
  socket.eose(&id);
  assert!(
    matches!(session.next().await.unwrap().unwrap(),SyncMessage::Received{event:accepted,..} if event==accepted)
  );
  assert!(session.next().await.is_none());
  assert_eq!(store.get_by_filters(&[Filter::default()]), [event]);
}

#[tokio::test]
async fn async_inventory_reconciliation_marks_shared_sent_and_received_metadata() {
  let store = AsyncEventStore::with_options(EventStoreOptions {
    verify_event: None,
    ..Default::default()
  });
  store.add(item(1)).await.unwrap();
  store.add(item(2)).await.unwrap();
  assert!(matches!(
    SyncInventory::from(store.clone()),
    SyncInventory::Store(_)
  ));
  let (socket, mut session) = start(
    store.clone(),
    Filter::default(),
    options(SyncDirection::Both),
    [2, 3],
  );
  pending(&mut session);
  drain_close(&socket);
  let first = socket.event().unwrap();
  assert_eq!(first, item(1));
  let (request, _) = socket.req().unwrap();
  socket.emit(&request, item(3));
  assert!(matches!(
    session.next().await.unwrap().unwrap(),
    SyncMessage::Received { .. }
  ));
  socket.eose(&request);
  socket.ack(&first, true, "");
  assert!(matches!(
    session.next().await.unwrap().unwrap(),
    SyncMessage::Sent { .. }
  ));
  assert!(session.next().await.is_none());
  for n in [1, 2, 3] {
    assert_eq!(store.get_seen_relays(&item(n).id), [URL]);
  }
}

#[tokio::test]
async fn sync_rejects_bad_limits_and_bounds_unscheduled_work() {
  let (socket, relay) = FakeSocket::new();
  for (concurrency, batch_size) in [(0, 1), (1, 0)] {
    let opts = RelaySyncOptions {
      concurrency,
      batch_size,
      ..Default::default()
    };
    let result = relay
      .sync(Vec::new(), Filter::default(), opts)
      .activate()
      .next()
      .await
      .unwrap()
      .unwrap_err();
    assert!(matches!(
      (concurrency, result),
      (0, SyncError::InvalidConcurrency) | (1, SyncError::InvalidBatchSize)
    ));
  }
  assert!(socket.empty());
  let mut opts = options(SyncDirection::Receive);
  opts.max_pending_ids = 1;
  let (_, mut session) = start(Vec::new(), Filter::default(), opts, [2, 3]);
  assert!(matches!(
    session.next().await.unwrap().unwrap_err(),
    SyncError::Backpressure(1)
  ));
}

#[tokio::test]
async fn sync_keeps_negotiating_when_first_round_transfers_are_blocked() {
  let (socket, relay) = FakeSocket::new();
  let mut options = options(SyncDirection::Send);
  options.concurrency = 1;
  let local = (0..96).map(item).collect::<Vec<_>>();
  let mut session = relay
    .sync(local, Filter::default(), options)
    .activate()
    .boxed();
  pending(&mut session);
  let (id, _, open) = socket.open().unwrap();
  let mut remote = peer(48..144);
  answer(&socket, &mut remote, &id, &open);
  pending(&mut session);
  let ClientMessage::NegMsg { message, .. } = socket.take() else {
    panic!("expected second protocol round")
  };
  let first = socket.event().unwrap();
  assert_eq!(first, item(0));
  assert!(socket.empty());
  answer(&socket, &mut remote, &id, &message);
  pending(&mut session);
  socket.close(&id);
  assert!(socket.empty());
  socket.ack(&first, true, "ready");
  assert!(matches!(
    session.next().await.unwrap().unwrap(), SyncMessage::Sent { event, .. } if event == first
  ));
  pending(&mut session);
  assert_eq!(socket.event().unwrap(), item(1));
  drop(session);
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_reconnect_ignores_stale_verdicts_and_replaces_the_pending_queue() {
  let (socket, relay) = FakeSocket::new();
  let mut options = options(SyncDirection::Send);
  options.concurrency = 1;
  options.reconnect = 1;
  let local = (0..96).map(item).collect::<Vec<_>>();
  let mut session = relay
    .sync(local, Filter::default(), options)
    .activate()
    .boxed();
  pending(&mut session);
  let (id, _, open) = socket.open().unwrap();
  answer(&socket, &mut peer(48..144), &id, &open);
  pending(&mut session);
  assert!(matches!(socket.take(), ClientMessage::NegMsg { .. }));
  let stale = socket.event().unwrap();
  assert_eq!(stale, item(0));
  socket.signal(Signal::Lost);
  pending(&mut session);
  socket.signal(Signal::Open);
  pending(&mut session);
  let (fresh, _, open) = socket.open().unwrap();
  assert_ne!(fresh, id);
  socket.ack(&stale, false, "expired");
  answer(&socket, &mut peer(1..96), &fresh, &open);
  pending(&mut session);
  socket.close(&fresh);
  let current = socket.event().unwrap();
  assert_eq!(current, stale);
  socket.ack(&current, true, "current");
  assert!(matches!(session.next().await.unwrap().unwrap(),
    SyncMessage::Sent { event, response, .. } if event == current && response.message == "current"
  ));
  assert!(session.next().await.is_none());
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_renegotiates_only_after_cancelling_stale_requests_and_pending_transfers() {
  let mut opts = options(SyncDirection::Receive);
  opts.reconnect = 1;
  opts.concurrency = 1;
  opts.batch_size = 1;
  let (socket, mut session) = start(Vec::new(), Filter::default(), opts, [2, 3]);
  pending(&mut session);
  let ClientMessage::NegClose { id: first } = socket.take() else {
    panic!()
  };
  let (stale, _) = socket.req().unwrap();
  socket.signal(Signal::Lost);
  pending(&mut session);
  socket.signal(Signal::Open);
  pending(&mut session);
  let (id, _, frame) = socket.open().unwrap();
  assert_ne!(id, first);
  socket.emit(&stale, item(2));
  answer(&socket, &mut peer([4]), &id, &frame);
  pending(&mut session);
  socket.close(&id);
  let (fresh, filter) = socket.req().unwrap();
  assert_eq!(filter.ids.unwrap(), [item(4).id]);
  socket.emit(&fresh, item(4));
  socket.eose(&fresh);
  assert!(
    matches!(session.next().await.unwrap().unwrap(),SyncMessage::Received{event,..} if event==item(4))
  );
  assert!(session.next().await.is_none());
  request_closed(&socket, &fresh);
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_aborts_without_shared_provenance_and_propagates_terminal_auth_only() {
  for abort in [false, true] {
    let store = EventStore::unverified();
    store.add(item(1)).unwrap();
    let (socket, relay) = FakeSocket::new();
    let mut opts = options(SyncDirection::Both);
    let token = CancellationToken::new();
    opts.signal = Some(token.clone());
    opts.auth.wait_for_auth = AuthRequirement::Disabled;
    let mut session = relay
      .sync(store.clone(), Filter::default(), opts)
      .activate()
      .boxed();
    pending(&mut session);
    let (id, _, _) = socket.open().unwrap();
    if abort {
      token.cancel();
    } else {
      socket.message(RelayMessage::NegErr {
        id: id.clone(),
        message: "auth-required: sign".into(),
      });
      assert!(
        session
          .next()
          .await
          .unwrap()
          .unwrap_err()
          .is_terminal_auth()
      );
    }
    assert!(session.next().await.is_none());
    socket.close(&id);
    assert!(store.get_seen_relays(&item(1).id).is_empty());
  }
  let mut opts = options(SyncDirection::Send);
  opts.auth.auth_retries = 0;
  let (socket, mut session) = start(vec![item(1)], Filter::default(), opts.clone(), []);
  pending(&mut session);
  drain_close(&socket);
  let event = socket.event().unwrap();
  socket.ack(&event, false, "auth-required: sign");
  assert!(
    session
      .next()
      .await
      .unwrap()
      .unwrap_err()
      .is_terminal_auth()
  );
  let (socket, mut session) = start(vec![item(1)], Filter::default(), opts, []);
  pending(&mut session);
  socket.signal(Signal::End);
  assert!(matches!(
    session.next().await.unwrap().unwrap(),
    SyncMessage::SendFailed {
      error: SyncSendError::Empty,
      ..
    }
  ));
  assert!(!SyncError::<Signal>::InvalidBatchSize.is_terminal_auth());
}

#[tokio::test]
async fn shared_event_lists_record_provenance_without_turning_into_write_stores() {
  use crate::helpers::is_from_relay;
  let list = SyncEventList::new([item(8), item(9), item(10)]);
  let selected = list
    .get_by_filters(&[Filter {
      since: Some(10),
      ..Default::default()
    }])
    .await
    .unwrap();
  assert_eq!(selected, [item(10)]);
  let (socket, mut session) = start(
    list.clone(),
    Filter::default(),
    options(SyncDirection::Both),
    [8, 11],
  );
  pending(&mut session);
  drain_close(&socket);
  assert!(is_from_relay(&list.get(&item(8).id).unwrap(), URL));
  let a = socket.event().unwrap();
  let (request, _) = socket.req().unwrap();
  let b = socket.event().unwrap();
  socket.emit(&request, item(11));
  socket.eose(&request);
  socket.ack(&a, true, "accepted");
  socket.ack(&b, false, "rejected");
  assert_eq!(session.collect::<Vec<_>>().await.len(), 3);
  assert!(is_from_relay(&list.get(&a.id).unwrap(), URL));
  assert!(!is_from_relay(&list.get(&b.id).unwrap(), URL));
  assert!(list.get(&item(11).id).is_none());
}

#[tokio::test]
async fn sync_auth_reopens_the_same_negotiation_and_shares_one_phase_per_transfer_wave() {
  use std::sync::atomic::{AtomicUsize, Ordering};
  let (socket, relay) = FakeSocket::new();
  let count = Arc::new(AtomicUsize::new(0));
  let invoked = count.clone();
  let resume = CancellationToken::new();
  let release = resume.clone();
  let mut opts = options(SyncDirection::Send);
  opts.auth.wait_for_auth = AuthRequirement::Pubkeys(Vec::new());
  opts.auth.on_auth_required = Some(Arc::new(move |context| {
    let release = release.clone();
    let index = invoked.fetch_add(1, Ordering::Relaxed);
    Box::pin(async move {
      if index == 0 {
        assert!(matches!(context.request, ClientMessage::NegOpen { .. }));
      } else {
        assert!(matches!(context.request, ClientMessage::Event(_)));
        release.cancelled().await;
      }
      Ok(())
    })
  }));
  let mut sync = relay
    .sync(vec![item(1), item(2)], Filter::default(), opts)
    .activate()
    .boxed();
  pending(&mut sync);
  let (id, _, _) = socket.open().unwrap();
  socket.message(RelayMessage::NegErr {
    id: id.clone(),
    message: "auth-required: sign".to_owned(),
  });
  pending(&mut sync);
  socket.close(&id);
  let (retry, _, frame) = socket.open().unwrap();
  assert_eq!(retry, id);
  answer(&socket, &mut peer([]), &retry, &frame);
  pending(&mut sync);
  socket.close(&id);
  for _ in 0..2 {
    let event = socket.event().unwrap();
    socket.ack(&event, false, "auth-required: again");
  }
  pending(&mut sync);
  assert_eq!(count.load(Ordering::Relaxed), 2);
  assert!(socket.empty());
  resume.cancel();
  pending(&mut sync);
  for _ in 0..2 {
    let event = socket.event().unwrap();
    socket.ack(&event, true, "accepted");
  }
  let results = sync.collect::<Vec<_>>().await;
  assert_eq!(results.len(), 2);
  assert!(
    results
      .iter()
      .all(|v| matches!(v, Ok(SyncMessage::Sent { .. })))
  );
  assert_eq!(count.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn receive_reuses_request_id_after_auth_and_relay_refusals_do_not_trigger_connection_retry() {
  let mut opts = options(SyncDirection::Receive);
  opts.auth.wait_for_auth = AuthRequirement::Pubkeys(Vec::new());
  opts.reconnect = 2;
  let (socket, mut session) = start(Vec::new(), Filter::default(), opts, [1]);
  pending(&mut session);
  drain_close(&socket);
  let (id, stored) = socket.req().unwrap();
  socket.message(RelayMessage::Closed {
    id: id.clone(),
    message: "auth-required: challenge".into(),
  });
  pending(&mut session);
  let (new_id, retry) = socket.req().unwrap();
  assert_eq!((id, stored), (new_id.clone(), retry));
  socket.message(RelayMessage::Closed {
    id: new_id,
    message: "blocked: policy".into(),
  });
  let error = session.next().await.unwrap().unwrap_err();
  assert!(matches!(
    error,
    SyncError::Relay(RelayClientError::Closed(_))
  ));
  assert!(session.next().await.is_none());
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_observers_share_the_wire_interaction_and_disposal_closes_it_once() {
  let (socket, relay) = FakeSocket::new();
  let source = relay.sync_observable(
    Vec::new(),
    Filter::default(),
    options(SyncDirection::Receive),
  );
  let mut first = rx::try_bounded(source.clone(), Capacity::new(1).unwrap());
  let mut second = rx::try_bounded(source, Capacity::new(1).unwrap());
  assert!(first.next().now_or_never().is_none());
  assert!(second.next().now_or_never().is_none());
  wait_for_frame(&socket).await;
  let (id, _, _) = socket.open().unwrap();
  drop(first);
  tokio::task::yield_now().await;
  assert!(socket.empty());
  drop(second);
  wait_for_frame(&socket).await;
  socket.close(&id);
  assert!(socket.empty());
}

#[tokio::test]
async fn sync_requests_at_most_five_hundred_ids_by_default() {
  let (socket, relay) = FakeSocket::new();
  let mut session = relay
    .sync(
      Vec::new(),
      Filter::default(),
      options(SyncDirection::Receive),
    )
    .activate()
    .boxed();
  pending(&mut session);
  let (id, _, frame) = socket.open().unwrap();
  let mut server = Negentropy::owned(build_storage_vector(&pairs(0..501)).unwrap(), 0).unwrap();
  answer(&socket, &mut server, &id, &frame);
  pending(&mut session);
  socket.close(&id);
  let (a, filter_a) = socket.req().unwrap();
  let (b, filter_b) = socket.req().unwrap();
  assert_eq!(
    filter_a.ids.unwrap(),
    (0..500).map(|n| item(n).id).collect::<Vec<_>>()
  );
  assert_eq!(filter_b.ids.unwrap(), [item(500).id]);
  socket.eose(&a);
  socket.eose(&b);
  assert!(session.next().await.is_none());
}

const SIGN_IN: &str = "auth-required: need to authenticate";

fn refuse_open(socket: &FakeSocket, id: &str, message: &str) {
  socket.message(RelayMessage::NegErr {
    id: id.into(),
    message: message.into(),
  });
}

#[tokio::test]
async fn sync_observers_receive_verbatim_errors_and_disconnects_terminate_without_reconnect() {
  for reason in [
    Some("test complete"),
    Some("Sync failed"),
    Some("restricted: denied"),
    None,
  ] {
    let (socket, relay) = FakeSocket::new();
    let mut opts = options(SyncDirection::Receive);
    if reason.is_some() {
      opts.reconnect = 3;
    }
    let source = relay.sync_observable(Vec::new(), Filter::default(), opts);
    let mut session = rx::try_bounded(source, Capacity::new(4).unwrap());
    assert!(session.next().now_or_never().is_none());
    wait_for_frame(&socket).await;
    let (id, _, _) = socket.open().unwrap();
    if let Some(reason) = reason {
      refuse_open(&socket, &id, reason);
    } else {
      socket.signal(Signal::Lost);
    }
    let DeliveryError::Source(SyncError::Negentropy(error)) =
      session.next().await.unwrap().unwrap_err()
    else {
      panic!()
    };
    assert_eq!(error.reason(), reason);
    match reason {
      None => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::Transport(Signal::Lost))
      )),
      Some("restricted: denied") => assert!(matches!(
        error,
        NegentropyError::Relay(RelayClientError::Closed(_))
      )),
      Some(val) => assert_eq!(error.to_string(), val),
    }
    assert!(session.next().await.is_none());
    if reason.is_some() {
      socket.close(&id);
    }
    assert!(socket.empty());
  }
}

#[tokio::test]
async fn unrelated_auth_blocked_requests_never_hold_up_a_fresh_negotiation() {
  use crate::relay::RelayReqMessage;
  let (socket, relay) = FakeSocket::new();
  let mut keep_alive = relay
    .raw_req(Filter::default(), Some("keep".into()))
    .activate();
  assert!(matches!(
    keep_alive.next().await,
    Some(Ok(RelayReqMessage::Open { .. }))
  ));
  assert_eq!(socket.req().unwrap().0, "keep");
  let mut blocked = relay
    .req_lifecycle(Filter::default(), Default::default())
    .activate();
  assert!(matches!(
    blocked.next().await,
    Some(Ok(RelayReqMessage::Open { .. }))
  ));
  let (req, _) = socket.req().unwrap();
  socket.message(RelayMessage::Closed {
    id: req,
    message: SIGN_IN.into(),
  });
  assert!(blocked.next().now_or_never().is_none());
  let mut session = relay
    .sync(
      Vec::new(),
      Filter::default(),
      options(SyncDirection::Receive),
    )
    .activate()
    .boxed();
  pending(&mut session);
  let (id, _, _) = socket.open().unwrap();
  refuse_open(&socket, &id, "test done");
  assert!(matches!(
    session.next().await.unwrap(),
    Err(SyncError::Negentropy(NegentropyError::Refused(_)))
  ));
  socket.close(&id);
  assert!(socket.empty());
  assert!(blocked.next().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn negotiation_reopens_after_external_auth_without_requiring_a_handler() {
  let (socket, relay) = FakeSocket::new();
  let mut session = relay
    .sync(
      Vec::new(),
      Filter::default(),
      options(SyncDirection::Receive),
    )
    .activate()
    .boxed();
  pending(&mut session);
  let (id, _, _) = socket.open().unwrap();
  refuse_open(&socket, &id, SIGN_IN);
  pending(&mut session);
  socket.close(&id);
  tokio::time::advance(Duration::from_millis(10)).await;
  pending(&mut session);
  assert!(socket.empty());
  let event = item(42);
  let mut auth = relay.auth(event.clone()).activate();
  assert!(auth.next().now_or_never().is_none());
  assert!(matches!(socket.take(),ClientMessage::Auth(sent) if sent == event));
  socket.ack(&event, true, "accepted");
  assert!(auth.next().await.unwrap().unwrap().accepted);
  pending(&mut session);
  let (retry, _, frame) = socket.open().unwrap();
  assert_eq!(id, retry);
  answer(&socket, &mut peer([]), &retry, &frame);
  assert!(session.next().await.is_none());
  socket.close(&retry);
  assert!(socket.empty());
}

#[tokio::test(start_paused = true)]
async fn sync_auth_retry_limits_context_and_handler_results_apply_to_negotiation() {
  use crate::relay::RelayAuthContext;
  use parking_lot::Mutex;
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  enum Outcome {
    Exhausted,
    ZeroRetries,
    Disabled,
    Timeout,
    HandlerError,
    Cancel,
  }
  for outcome in [
    Outcome::Exhausted,
    Outcome::ZeroRetries,
    Outcome::Disabled,
    Outcome::Timeout,
    Outcome::HandlerError,
    Outcome::Cancel,
  ] {
    let (socket, relay) = FakeSocket::new();
    let mut opts = options(SyncDirection::Receive);
    let token = CancellationToken::new();
    opts.signal = Some(token.clone());
    let calls = Arc::new(Mutex::new(Vec::<RelayAuthContext>::new()));
    let recorded = calls.clone();
    opts.auth.on_auth_required = Some(Arc::new(move |context| {
      recorded.lock().push(context);
      Box::pin(async move {
        if outcome == Outcome::HandlerError {
          Err("nope".into())
        } else {
          Ok(())
        }
      })
    }));
    match outcome {
      Outcome::Exhausted => opts.auth.wait_for_auth = AuthRequirement::Pubkeys(Vec::new()),
      Outcome::ZeroRetries => opts.auth.auth_retries = 0,
      Outcome::Disabled => opts.auth.wait_for_auth = AuthRequirement::Disabled,
      Outcome::Timeout => opts.auth.auth_timeout = Some(Duration::from_millis(30)),
      Outcome::HandlerError => {}
      Outcome::Cancel => opts.auth.auth_timeout = None,
    }
    let filter = Filter {
      kinds: Some(vec![1]),
      ..Default::default()
    };
    let mut session = relay
      .sync(Vec::new(), filter.clone(), opts)
      .activate()
      .boxed();
    pending(&mut session);
    let (id, initial, _) = socket.open().unwrap();
    assert_eq!(filter, initial);
    refuse_open(&socket, &id, SIGN_IN);
    if outcome == Outcome::Exhausted {
      pending(&mut session);
      socket.close(&id);
      let (retry, next, _) = socket.open().unwrap();
      assert_eq!(retry, id);
      assert_eq!(next, filter);
      refuse_open(&socket, &id, SIGN_IN);
    }
    if outcome == Outcome::Cancel {
      pending(&mut session);
      assert_eq!(calls.lock().len(), 1);
      assert!(!calls.lock()[0].signal.is_cancelled());
      token.cancel();
    } else {
      let error = session.next().await.unwrap().unwrap_err();
      assert!(error.is_terminal_auth());
      let SyncError::Negentropy(NegentropyError::Relay(client)) = &error else {
        panic!("expected negotiation auth failure, got {error:?}");
      };
      assert_eq!(client.reason(), Some(SIGN_IN));
      match outcome {
        Outcome::Timeout => assert!(matches!(client, RelayClientError::AuthTimeout(_))),
        Outcome::HandlerError => {
          assert!(matches!(client,RelayClientError::AuthHandler{cause,..} if cause=="nope"))
        }
        _ => assert!(matches!(client, RelayClientError::AuthRequired(_))),
      }
    }
    assert!(session.next().await.is_none());
    socket.close(&id);
    assert!(socket.empty());
    let contexts = calls.lock();
    if matches!(outcome, Outcome::Disabled | Outcome::ZeroRetries) {
      assert!(contexts.is_empty());
    } else {
      assert_eq!(contexts.len(), 1);
      let ctx = &contexts[0];
      assert_eq!(ctx.reason, SIGN_IN);
      assert!(
        matches!(&ctx.request,ClientMessage::NegOpen{id: sent,filter:query,..} if sent==&id && query==&filter)
      );
      assert!(ctx.signal.is_cancelled());
    }
  }
}

#[tokio::test]
async fn concurrent_send_refusals_exhaust_one_shared_authentication_phase() {
  use std::sync::atomic::{AtomicUsize, Ordering};
  let calls = Arc::new(AtomicUsize::new(0));
  let seen = calls.clone();
  let mut opts = options(SyncDirection::Send);
  opts.concurrency = 3;
  opts.auth.wait_for_auth = AuthRequirement::Pubkeys(Vec::new());
  opts.auth.on_auth_required = Some(Arc::new(move |_| {
    seen.fetch_add(1, Ordering::Relaxed);
    Box::pin(async { Ok(()) })
  }));
  let (socket, mut session) = start(vec![item(1), item(2), item(3)], Filter::default(), opts, []);
  pending(&mut session);
  drain_close(&socket);
  for round in 0..2 {
    for _ in 0..3 {
      let event = socket.event().unwrap();
      socket.ack(&event, false, SIGN_IN);
    }
    if round == 0 {
      pending(&mut session);
    }
  }
  let error = session.next().await.unwrap().unwrap_err();
  assert!(matches!(
    error,
    SyncError::Relay(RelayClientError::AuthRequired(_))
  ));
  assert!(session.next().await.is_none());
  assert_eq!(calls.load(Ordering::Relaxed), 1);
  assert!(socket.empty());
}

#[tokio::test]
async fn shared_inventory_uses_a_single_hydration_query_per_database_page() {
  use crate::store::{AsyncEventDatabase, EventDatabase};
  use parking_lot::Mutex;
  use std::convert::Infallible;

  #[derive(Clone, Default)]
  struct Database(Arc<Mutex<Vec<usize>>>);
  impl EventDatabase for Database {
    type Error = Infallible;

    fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<crate::Event>, Infallible> {
      self
        .0
        .lock()
        .push(filters[0].ids.as_ref().map_or(0, Vec::len));
      Ok(
        (1..=4)
          .map(item)
          .filter(|event| filters[0].matches(event))
          .collect(),
      )
    }

    fn transaction(&self, _: Option<&crate::Event>, _: &[String]) -> Result<(), Infallible> {
      panic!("shared provenance cannot change signed events")
    }
  }

  #[async_trait]
  impl AsyncEventDatabase for Database {
    type Error = Infallible;

    async fn get_by_filters(&self, filters: &[Filter]) -> Result<Vec<crate::Event>, Infallible> {
      EventDatabase::get_by_filters(self, filters)
    }

    async fn transaction(
      &self,
      add: Option<&crate::Event>,
      remove: &[String],
    ) -> Result<(), Infallible> {
      EventDatabase::transaction(self, add, remove)
    }
  }

  async fn reconcile(store: impl Into<SyncStore>) {
    let (socket, mut session) = start(
      store,
      Filter::default(),
      options(SyncDirection::Both),
      1..=4,
    );
    assert!(session.next().await.is_none());
    drain_close(&socket);
    assert!(socket.empty());
  }

  let trusted = || EventStoreOptions {
    verify_event: None,
    ..Default::default()
  };
  let db = Database::default();
  let sync = EventStore::with_database(trusted(), db.clone()).unwrap();
  reconcile(sync.clone()).await;
  assert_eq!(*db.0.lock(), [0, 4]);
  db.0.lock().clear();
  let asynchronous = AsyncEventStore::with_database(trusted(), db.clone())
    .await
    .unwrap();
  reconcile(asynchronous.clone()).await;
  assert_eq!(*db.0.lock(), [0, 4]);
  for id in (1..=4).map(|n| item(n).id) {
    assert_eq!(sync.get_seen_relays(&id), [URL]);
    assert_eq!(asynchronous.get_seen_relays(&id), [URL]);
  }
}

#[test]
fn empty_selector_sync_and_negentropy_complete_without_readiness_or_relay_traffic() {
  let (socket, relay) = FakeSocket::new();
  relay.set_ready(false);
  let filters = [
    Filter {
      authors: Some(vec![]),
      ..Default::default()
    },
    Filter {
      tags: [("&t".into(), vec![])].into(),
      ..Default::default()
    },
  ];
  for filter in filters {
    let mut rounds = relay
      .negentropy(pairs([]), filter.clone(), fixed())
      .activate();
    assert!(matches!(rounds.next().now_or_never(), Some(None)));
    let mut transfers = relay
      .sync(Vec::new(), filter.clone(), Default::default())
      .activate();
    assert!(matches!(transfers.next().now_or_never(), Some(None)));
    let client = relay.client();
    let rounds = client.negentropy(pairs([]), filter.clone(), fixed());
    let transfers = client.sync(Vec::new(), filter, Default::default());
    assert!(matches!(
      rx::last_value_from(rounds).now_or_never(),
      Some(Err(rx::ValueError::Empty))
    ));
    assert!(matches!(
      rx::last_value_from(transfers).now_or_never(),
      Some(Err(rx::ValueError::Empty))
    ));
  }
  assert!(socket.empty());
}

#[tokio::test]
async fn invalid_sync_options_take_precedence_over_empty_selectors() {
  let (socket, relay) = FakeSocket::new();
  let filter = Filter {
    kinds: Some(vec![]),
    ..Default::default()
  };
  let options = RelaySyncOptions {
    concurrency: 0,
    ..Default::default()
  };
  let result =
    rx::first_value_from(relay.sync_observable(Vec::new(), filter.clone(), options)).await;
  assert!(matches!(
    result,
    Err(rx::ValueError::Source(SyncError::InvalidConcurrency))
  ));
  let options = RelaySyncOptions {
    batch_size: 0,
    ..Default::default()
  };
  let result = rx::first_value_from(relay.sync_observable(Vec::new(), filter, options)).await;
  assert!(matches!(
    result,
    Err(rx::ValueError::Source(SyncError::InvalidBatchSize))
  ));
  assert!(socket.empty());
}

mod burst;
