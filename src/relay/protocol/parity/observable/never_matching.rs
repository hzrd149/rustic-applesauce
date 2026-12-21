use super::*;
use crate::rx::{BehaviorSubject, ObservableExt, Observer, Termination};

fn opened(filters: Vec<Filter>) -> RelayReqMessage {
  RelayReqMessage::Open {
    id: "sub1".into(),
    from: URL.into(),
    filters,
  }
}

fn eose() -> RelayReqMessage {
  RelayReqMessage::Eose {
    id: "sub1".into(),
    from: URL.into(),
  }
}

#[tokio::test]
async fn relay_req_strips_impossible_selectors_before_admission_and_search_splitting() {
  let mut wire = TestWire::new();
  wire.capabilities.multiple_filters = false;
  let relay = Relay::new(Nip01Codec::new(wire.clone()));
  let keep = filter(json!({"kinds":[1]}));
  let mut req = values(relay.req_observable(
    vec![
      keep.clone(),
      filter(json!({"authors":[]})),
      filter(json!({"#t":[]})),
      filter(json!({"#t":[],"&t":["would-be-broadened"]})),
      filter(json!({"search":"bad","&t":[]})),
    ],
    Some("sub1".into()),
  ));
  assert_eq!(read(&mut req).await, opened(vec![keep.clone()]));
  assert_eq!(wire.values(), [json!(["REQ","sub1",{"kinds":[1]}])]);
  assert_eq!(relay.reqs()["sub1"], [keep]);
}

#[tokio::test]
async fn relay_impossible_requests_complete_locally_and_subscriptions_remain_live_after_eose() {
  let (wire, relay) = pair();
  let mut finite = values(relay.request_observable(
    vec![
      filter(json!({"ids":[]})),
      filter(json!({"kinds":[1],"&t":[]})),
    ],
    None,
  ));
  assert!(finite.next().await.is_none());
  let mut live = values(relay.subscription_observable(filter(json!({"kinds":[]})), None));
  assert_eq!(read(&mut live).await, SubscriptionEvent::Eose);
  pending(&mut live);
  let mut raw = relay
    .raw_req(Vec::<Filter>::new(), Some("sub1".into()))
    .activate();
  assert_eq!(item(&mut raw).await, opened(Vec::new()));
  pending(&mut raw);
  assert_eq!(item(&mut raw).await, eose());
  pending(&mut raw);
  assert_eq!(wire.channel.receiver_count(), 1);
  assert!(relay.reqs().is_empty());
  assert!(wire.values().is_empty());
}

#[tokio::test]
async fn relay_impossible_req_emits_open_during_subscribe_and_defers_eose_until_the_next_turn() {
  let (wire, relay) = pair();
  let filters = BehaviorSubject::shared(filter(json!({"#p":[]})));
  let raw = relay.req_observable(filters.clone().into_cloneable_boxed(), Some("sub1".into()));
  let (values, mut received) = tokio::sync::mpsc::channel(2);
  let (done, mut completed) = tokio::sync::mpsc::channel(1);
  let _subscriber = raw.subscribe_with_callback(
    move |message| values.try_send(message).unwrap(),
    move |end| done.try_send(end).unwrap(),
  );
  assert_eq!(received.try_recv().unwrap(), opened(Vec::new()));
  assert!(received.is_empty());
  assert_eq!(
    tokio::time::timeout(SECOND, received.recv()).await.unwrap(),
    Some(eose())
  );
  assert!(completed.is_empty());
  filters.on_termination(Termination::Completed);
  assert_eq!(completed.recv().await, Some(Termination::Completed));
  assert!(wire.values().is_empty());
}

#[tokio::test]
async fn relay_switching_matchability_closes_only_open_ids_and_cancels_stale_local_eose() {
  let (wire, relay) = pair();
  let mut filters = BehaviorSubject::shared(vec![filter(json!({"kinds":[]}))]);
  let mut req =
    values(relay.req_observable(filters.clone().into_cloneable_boxed(), Some("sub1".into())));
  assert_eq!(read(&mut req).await, opened(Vec::new()));
  assert_eq!(read(&mut req).await, eose());
  assert!(wire.values().is_empty());
  let keep = filter(json!({"kinds":[1]}));
  let _ = filters.on_next(vec![keep.clone()]);
  assert_eq!(read(&mut req).await, opened(vec![keep.clone()]));
  assert_eq!(wire.values(), [json!(["REQ","sub1",{"kinds":[1]}])]);
  let _ = filters.on_next(vec![filter(json!({"kinds":[1],"authors":[]}))]);
  assert_eq!(read(&mut req).await, opened(Vec::new()));
  assert_eq!(read(&mut req).await, eose());
  assert_eq!(wire.values()[1], json!(["CLOSE", "sub1"]));
  assert!(relay.reqs().is_empty());
  let _ = filters.on_next(Vec::new());
  let _ = filters.on_next(vec![keep.clone()]);
  assert_eq!(read(&mut req).await, opened(Vec::new()));
  assert_eq!(read(&mut req).await, opened(vec![keep]));
  pending(&mut req);
  assert_eq!(wire.values()[2], json!(["REQ","sub1",{"kinds":[1]}]));
  filters.on_termination(Termination::Completed);
  assert!(req.next().await.is_none());
  assert_eq!(wire.values()[3], json!(["CLOSE", "sub1"]));
  assert_eq!(wire.values().len(), 4);
}

#[test]
fn relay_impossible_count_emits_exactly_zero_synchronously_without_readiness_or_a_runtime() {
  let (wire, relay) = pair();
  relay.set_ready(false);
  for selectors in [vec![filter(json!({"kinds":[]}))], Vec::new()] {
    let responses = Arc::new(Mutex::new(Vec::new()));
    let sink = responses.clone();
    let done = Arc::new(AtomicBool::new(false));
    let completion = done.clone();
    let _subscriber = relay
      .count_observable(selectors, None)
      .subscribe_with_callback(
        move |value| sink.lock().push(serde_json::to_value(value).unwrap()),
        move |result| completion.store(result == Termination::Completed, Ordering::SeqCst),
      );
    assert_eq!(*responses.lock(), [json!({"count":0})]);
    assert!(done.load(Ordering::SeqCst));
  }
  assert!(wire.values().is_empty());
}

#[tokio::test]
async fn relay_count_sends_only_possible_filters_and_calls_on_sent_only_for_real_frames() {
  let (wire, relay) = pair();
  let writes = Arc::new(AtomicUsize::default());
  let sent = writes.clone();
  let options = RelayCountOptions {
    id: Some("count1".into()),
    on_sent: Some(Arc::new(move || {
      sent.fetch_add(1, Ordering::SeqCst);
    })),
    ..Default::default()
  };
  let mut local = relay
    .count_with_options(filter(json!({"&t":[]})), options.clone())
    .activate();
  assert_eq!(item(&mut local).await, RelayCountResponse::default());
  assert_eq!(writes.load(Ordering::SeqCst), 0);
  let mut mixed = values(relay.count_observable(
    vec![
      filter(json!({"kinds":[1]})),
      filter(json!({"ids":[]})),
      filter(json!({"#t":[],"&t":["would-be-broadened"]})),
    ],
    Some(options),
  ));
  pending(&mut mixed);
  assert_eq!(wire.values(), [json!(["COUNT","count1",{"kinds":[1]}])]);
  assert_eq!(writes.load(Ordering::SeqCst), 1);
  wire.reply(json!(["COUNT","count1",{"count":4}]));
  assert_eq!(read(&mut mixed).await.count, 4);
}
