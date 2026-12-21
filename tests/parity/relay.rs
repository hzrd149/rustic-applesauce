use futures_util::{FutureExt, StreamExt};
use rustic_applesauce::{
  Event, Filter,
  relay::{
    RelayCountOptions, RelayPublishResponse, RelayReqMessage, RelayRequestOptions,
    RelaySubscriptionOptions, SubscriptionEvent, client::RelayPool,
  },
  rx::{self, ObservableExt, Observer, Subject},
  streams::Capacity,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

use super::{next, receive, send};

fn filter(kind: u64) -> Filter {
  Filter {
    kinds: Some(vec![kind]),
    ..Default::default()
  }
}

fn message(value: RelayReqMessage) -> Value {
  match value {
    RelayReqMessage::Open { id, from, filters } => {
      json!({"type":"OPEN", "id":id, "from":from, "filters":filters})
    }
    RelayReqMessage::Event { id, from, event } => {
      json!({"type":"EVENT", "id":id, "from":from, "event":event})
    }
    RelayReqMessage::Eose { id, from } => json!({"type":"EOSE", "id":id, "from":from}),
    RelayReqMessage::Closed { id, from, reason } => {
      json!({"type":"CLOSED", "id":id, "from":from, "reason":reason})
    }
  }
}

fn verdict(value: RelayPublishResponse) -> Value {
  assert!(value.error.is_none());
  json!({"ok":value.ok, "message":value.message, "from":value.from})
}

#[tokio::test]
async fn relay_client_matches_the_pinned_websocket_trace() {
  tokio::time::timeout(Duration::from_secs(15), run())
    .await
    .expect("loopback trace timed out");
}

async fn run() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  // Only the ephemeral loopback address differs from the JavaScript fixture.
  let trace: Value =
    serde_json::from_str(&include_str!("relay.json").replace("ws://localhost/", &url)).unwrap();
  let note: Event = serde_json::from_value(trace["note"].clone()).unwrap();
  let auth: Event = serde_json::from_value(trace["auth"].clone()).unwrap();
  let expected = &trace["results"];
  let (pool, driver) = RelayPool::new().unwrap();
  let driver = tokio::spawn(driver);
  let relay = pool.relay(&url).unwrap();
  let capacity = Capacity::new(8).unwrap();
  let mut filters = Subject::<Filter>::shared();
  let raw = relay.req_with_options(
    filters.clone().into_cloneable_boxed(),
    Some("shared".into()),
  );
  let live = relay.subscription_with_options(
    filter(1),
    RelaySubscriptionOptions {
      id: Some("live".into()),
      ..Default::default()
    },
  );
  assert!(listener.accept().now_or_never().is_none());
  let mut live = rx::try_bounded(live, capacity);
  assert!(live.next().now_or_never().is_none());
  let mut peer = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  let mut sent = vec![receive(&mut peer).await];

  let impossible = Filter {
    authors: Some(vec![]),
    ..Default::default()
  };
  let local = relay.req_with_options(impossible.clone(), Some("empty".into()));
  let mut local = rx::try_bounded(local, capacity);
  let opened = message(next(&mut local).await);
  let ended = message(next(&mut local).await);
  assert_eq!(json!([opened, ended]), expected["emptyReq"]);
  assert!(local.next().now_or_never().is_none());
  drop(local);
  let empty = relay.request(impossible.clone());
  let sync = relay.sync(Vec::new(), impossible.clone(), Default::default());
  let negotiation = relay.negentropy(Vec::<Event>::new(), impossible.clone(), Default::default());
  for (name, complete) in [
    (
      "emptyRequest",
      rx::try_bounded(empty, capacity).next().await.is_none(),
    ),
    (
      "emptySync",
      rx::try_bounded(sync, capacity).next().await.is_none(),
    ),
    (
      "emptyNegotiation",
      rx::try_bounded(negotiation, capacity)
        .next()
        .await
        .is_none(),
    ),
  ] {
    assert!(complete);
    assert_eq!(expected[name], json!(["complete"]));
  }
  let zero = rx::last_value_from(relay.count(impossible.clone()))
    .await
    .unwrap();
  assert_eq!(json!(zero), expected["emptyCount"]);

  let mut first = rx::try_bounded(raw.clone(), capacity);
  assert!(first.next().now_or_never().is_none());
  let _ = filters.on_next(filter(1));
  let mut a = vec![message(next(&mut first).await)];
  sent.push(receive(&mut peer).await);
  let mut late = rx::try_bounded(raw, capacity);
  assert!(late.next().now_or_never().is_none());
  send(&mut peer, json!(["EVENT", "unrelated", note])).await;
  send(&mut peer, json!(["EVENT", "shared", note])).await;
  a.push(message(next(&mut first).await));
  let mut b = vec![message(next(&mut late).await)];
  let _ = filters.on_next(filter(2));
  sent.push(receive(&mut peer).await);
  send(&mut peer, json!(["EOSE", "shared"])).await;
  for _ in 0..2 {
    a.push(message(next(&mut first).await));
    b.push(message(next(&mut late).await));
  }
  assert_eq!(json!(a), expected["first"]);
  drop(first);
  send(&mut peer, json!(["CLOSED", "shared", "done"])).await;
  b.push(message(next(&mut late).await));
  assert!(late.next().await.is_none());
  b.push(json!("complete"));
  assert_eq!(json!(b), expected["late"]);

  let finite = relay.request_with_options(
    filter(1),
    RelayRequestOptions {
      id: Some("finite".into()),
      ..Default::default()
    },
  );
  let mut finite = rx::try_bounded(finite, capacity);
  assert!(finite.next().now_or_never().is_none());
  sent.push(receive(&mut peer).await);
  send(&mut peer, json!(["EVENT", "finite", note])).await;
  send(&mut peer, json!(["EOSE", "finite"])).await;
  send(&mut peer, json!(["EVENT", "finite", note])).await;
  let received = next(&mut finite).await;
  assert!(finite.next().await.is_none());
  assert_eq!(json!([received, "complete"]), expected["finite"]);
  sent.push(receive(&mut peer).await);
  send(&mut peer, json!(["EOSE", "live"])).await;
  send(&mut peer, json!(["EVENT", "live", note])).await;
  assert_eq!(next(&mut live).await, SubscriptionEvent::Eose);
  let SubscriptionEvent::Event(received) = next(&mut live).await else {
    panic!("expected live event")
  };
  assert_eq!(json!(["EOSE", received]), expected["live"]);

  let count = relay.count_with_options(
    vec![impossible, filter(1)],
    RelayCountOptions {
      id: Some("total".into()),
      ..Default::default()
    },
  );
  let (count, ()) = tokio::join!(rx::last_value_from(count), async {
    sent.push(receive(&mut peer).await);
    send(&mut peer, json!(["COUNT","ignored",{"count":99}])).await;
    send(
      &mut peer,
      json!(["COUNT","total",{"count":1,"approximate":false}]),
    )
    .await;
  });
  assert_eq!(json!(count.unwrap()), expected["count"]);
  let (published, ()) = tokio::join!(relay.publish(note.clone()), async {
    sent.push(receive(&mut peer).await);
    send(&mut peer, json!(["OK", auth.id, false, "ignored"])).await;
    send(&mut peer, json!(["OK", note.id, true, "saved"])).await;
  });
  assert_eq!(verdict(published.unwrap()), expected["publish"]);
  send(&mut peer, json!(["AUTH", "nonce"])).await;
  let challenge = relay
    .challenge_observable()
    .filter_map(|value| value)
    .into_cloneable_boxed();
  assert_eq!(rx::first_value_from(challenge).await.unwrap(), "nonce");
  let (authenticated, ()) = tokio::join!(relay.auth(auth.clone()), async {
    sent.push(receive(&mut peer).await);
    send(&mut peer, json!(["OK", auth.id, true, "identified"])).await;
  });
  assert_eq!(verdict(authenticated.unwrap()), expected["auth"]);
  assert_eq!(json!(relay.authenticated_as()), expected["authenticatedAs"]);
  drop(live);
  sent.push(receive(&mut peer).await);
  assert_eq!(json!(sent), trace["sent"]);
  assert!(pool.shutdown());
  driver.await.unwrap().unwrap();
}
