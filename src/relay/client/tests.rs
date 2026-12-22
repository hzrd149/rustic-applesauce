use std::time::Duration;

use futures_util::{FutureExt, StreamExt};
use serde_json::json;
use tokio::time::timeout;

use super::*;
use crate::{
  relay::support::test_socket::{FakeSocket, Observation, item},
  rx,
  store::SyncPair,
  streams::Capacity,
};

async fn wait_for_frame(socket: &FakeSocket) {
  timeout(Duration::from_secs(3), async {
    while socket.empty() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
}

async fn closed(socket: &FakeSocket, id: String) {
  wait_for_frame(socket).await;
  assert_eq!(socket.take(), ClientMessage::Close { id });
  assert!(socket.empty());
}

#[tokio::test]
async fn relay_client_and_pool_keep_explicit_drivers_and_native_options() {
  let url = "wss://relay.example.com/";
  let (relay, driver) = Relay::new(url).unwrap();
  assert_eq!(relay.url(), url);
  assert_eq!(relay.options(), &RelayOptions::default());
  relay.close();
  driver.await.unwrap();
  let options = RelayOptions {
    keep_alive: Duration::from_secs(77),
    ..Default::default()
  };
  let (relay, driver) = Relay::with_options(url, options.clone()).unwrap();
  assert_eq!(relay.options(), &options);
  relay.close();
  driver.await.unwrap();
  let (pool, driver) = RelayPool::new().unwrap();
  assert!(pool.shutdown());
  driver.await.unwrap();
}

#[tokio::test]
async fn relay_client_observes_each_challenge_with_or_without_a_passive_cursor() {
  use Observation::*;
  for (mode, idle, one, two) in [
    (Passive, 1, 2, 3),
    (WhileActive, 0, 2, 3),
    (RepliesOnly, 0, 1, 2),
  ] {
    let (socket, native) = FakeSocket::with_observation(mode);
    let relay = native.client();
    assert_eq!(socket.observers(), idle);
    let mut replies = relay.observed_events();
    assert_eq!(socket.observers(), one);
    let parallel = relay.observed_events();
    assert_eq!(socket.observers(), two);
    drop(parallel);
    socket.message(RelayMessage::Auth("challenge".into()));
    assert!(replies.next().await.is_some());
    assert_eq!(relay.challenge().as_deref(), Some("challenge"));
    assert_eq!(native.challenge(), relay.challenge());
    drop(replies);
    assert_eq!(socket.observers(), idle);
  }
}

#[tokio::test]
async fn relay_client_req_uses_one_wire_id_until_the_last_listener_leaves() {
  let (socket, native) = FakeSocket::new();
  let relay = native.client();
  let filter = Filter::default();
  for (source, expected) in [
    (relay.req(filter.clone()), None),
    (relay.req_with_id(filter.clone(), "raw"), Some("raw")),
    (
      relay.req_with_options(filter.clone(), Some("fixed".to_owned())),
      Some("fixed"),
    ),
  ] {
    assert!(socket.empty());
    let mut a = rx::try_bounded(source.clone(), Capacity::new(4).unwrap());
    let mut b = rx::try_bounded(source, Capacity::new(4).unwrap());
    let open = a.next().await.unwrap().unwrap();
    let (id, sent) = socket.req().unwrap();
    assert_eq!(sent, filter);
    assert_eq!(id, expected.unwrap_or(&id));
    assert_eq!(
      open,
      RelayReqMessage::Open {
        from: relay.url().into(),
        id: id.clone(),
        filters: vec![filter.clone()],
      }
    );
    assert!(b.next().now_or_never().is_none());
    assert!(socket.empty());
    socket.eose(&id);
    assert_eq!(
      a.next().await.unwrap().unwrap(),
      b.next().await.unwrap().unwrap()
    );
    drop(a);
    tokio::task::yield_now().await;
    assert!(socket.empty());
    drop(b);
    closed(&socket, id).await;
  }
}

#[tokio::test]
async fn relay_client_finishes_requests_at_eose_and_keeps_subscriptions_live() {
  let (socket, native) = FakeSocket::new();
  let relay = native.client();
  let filter = Filter::default();
  let options = RelayRequestOptions {
    id: Some("finite".into()),
    ..Default::default()
  };
  for (source, expected) in [
    (relay.request(filter.clone()), None),
    (
      relay.request_with_id(filter.clone(), "request"),
      Some("request"),
    ),
    (
      relay.request_with_options(filter.clone(), options),
      Some("finite"),
    ),
  ] {
    let (event, id) = tokio::join!(last_value_from(source), async {
      wait_for_frame(&socket).await;
      let (id, _) = socket.req().unwrap();
      assert_eq!(id, expected.unwrap_or(&id));
      socket.emit(&id, item(1));
      socket.eose(&id);
      id
    });
    assert_eq!(event.unwrap(), item(1));
    closed(&socket, id).await;
  }

  let options = RelaySubscriptionOptions {
    id: Some("live".into()),
    ..Default::default()
  };
  for (source, expected) in [
    (relay.subscription(filter.clone()), None),
    (
      relay.subscription_with_id(filter.clone(), "sub"),
      Some("sub"),
    ),
    (
      relay.subscription_with_options(filter, options),
      Some("live"),
    ),
  ] {
    let mut stream = rx::try_bounded(source, Capacity::new(3).unwrap());
    assert!(stream.next().now_or_never().is_none());
    wait_for_frame(&socket).await;
    let (id, _) = socket.req().unwrap();
    assert_eq!(id, expected.unwrap_or(&id));
    socket.eose(&id);
    socket.emit(&id, item(2));
    assert_eq!(
      stream.next().await.unwrap().unwrap(),
      SubscriptionEvent::Eose
    );
    assert_eq!(
      stream.next().await.unwrap().unwrap(),
      SubscriptionEvent::Event(item(2))
    );
    drop(stream);
    closed(&socket, id).await;
  }
}

#[tokio::test]
async fn relay_client_count_correlates_responses_and_multiplex_disposes_its_frame() {
  let (socket, native) = FakeSocket::new();
  let relay = native.client();
  let filter = Filter::default();
  let options = RelayCountOptions {
    id: Some("stats".into()),
    ..Default::default()
  };
  for (source, expected) in [
    (relay.count(filter.clone()), None),
    (relay.count_with_id(filter.clone(), "count"), Some("count")),
    (
      relay.count_with_options(filter.clone(), options),
      Some("stats"),
    ),
  ] {
    let (count, ()) = tokio::join!(last_value_from(source), async {
      wait_for_frame(&socket).await;
      let ClientMessage::Count { id, filters } = socket.take() else {
        panic!("COUNT expected");
      };
      assert_eq!(filters.as_slice(), std::slice::from_ref(&filter));
      assert_eq!(id, expected.unwrap_or(&id));
      socket.message(RelayMessage::Count {
        id: "ignored".into(),
        response: json!({"count":9}),
      });
      socket.message(RelayMessage::Count {
        id,
        response: json!({"count":5}),
      });
    });
    assert_eq!(count.unwrap().count, 5);
    assert!(socket.empty());
  }
  let id = String::from("custom");
  let open = ClientMessage::Req {
    id: id.clone(),
    filters: vec![filter],
  };
  let source = relay.multiplex(
    open.clone(),
    Some(ClientMessage::Close { id: id.clone() }),
    |message| matches!(message, RelayMessage::Notice(_)),
  );
  let (notice, ()) = tokio::join!(rx::first_value_from(source), async {
    wait_for_frame(&socket).await;
    assert_eq!(socket.take(), open);
    socket.eose(&id);
    socket.message(RelayMessage::Notice("ok".into()));
  });
  assert_eq!(notice.unwrap(), RelayMessage::Notice("ok".into()));
  closed(&socket, id).await;
}

#[tokio::test(start_paused = true)]
async fn client_id_overrides_keep_the_relay_deadlines_and_reconnect_policy() {
  use crate::relay::{RelayClientError, RetryPolicy};
  use crate::streams::SendError;

  let (socket, native) = FakeSocket::new();
  let relay = native
    .with_runtime_options(RelayOptions {
      request_reconnect: RetryPolicy::never(),
      subscription_reconnect: RetryPolicy::never(),
      publish_retry: RetryPolicy::never(),
      count_timeout: Duration::from_millis(35),
      publish_timeout: Duration::from_millis(80),
      event_timeout: Duration::from_millis(25),
      ..Default::default()
    })
    .client();
  let filter = Filter::default();
  *socket.fail.lock() = Some(SendError::NotOpen);
  assert!(matches!(
    last_value_from(relay.request_with_id(filter.clone(), "request")).await,
    Err(ValueError::Source(RelayClientFailure {
      error: RelayClientError::Admission(SendError::NotOpen),
      ..
    }))
  ));
  *socket.fail.lock() = Some(SendError::NotOpen);
  assert!(matches!(
    last_value_from(relay.subscription_with_id(filter.clone(), "sub")).await,
    Err(ValueError::Source(RelayClientFailure {
      error: RelayClientError::Admission(SendError::NotOpen),
      ..
    }))
  ));
  assert!(socket.empty());

  for (source, id, duration) in [
    (
      relay.count_with_id(filter.clone(), "inherited"),
      "inherited",
      Duration::from_millis(35),
    ),
    (
      relay.count_with_options(
        filter.clone(),
        RelayCountOptions {
          id: Some("explicit".into()),
          timeout: RelayCountOptions::default().timeout,
          ..relay.count_options()
        },
      ),
      "explicit",
      Duration::from_secs(10),
    ),
  ] {
    assert!(matches!(
      last_value_from(source).await,
      Err(ValueError::Source(RelayClientFailure {
        error: RelayClientError::CountTimeout(actual),
        ..
      })) if actual == duration
    ));
    assert_eq!(
      socket.take(),
      ClientMessage::Count {
        id: id.into(),
        filters: vec![filter.clone()],
      }
    );
  }

  let settings = relay.publish_options();
  assert_eq!(settings.timeout, Some(Duration::from_millis(80)));
  assert_eq!(relay.authenticate_options().timeout, settings.timeout);
  assert!(matches!(
    relay.publish_with_options(item(1), settings).await,
    Err(ValueError::Source(RelayClientFailure {
      error: RelayClientError::EventTimeout(actual),
      ..
    })) if actual == Duration::from_millis(25)
  ));
  assert_eq!(socket.take(), ClientMessage::Event(item(1)));
  assert!(socket.empty());
}

#[tokio::test]
async fn relay_client_event_publish_and_auth_return_the_correlated_verdict() {
  let (socket, native) = FakeSocket::new();
  let relay = native.client();
  let event = item(8);
  let reply = |frame: ClientMessage| {
    let socket = &socket;
    let event = &event;
    async move {
      wait_for_frame(socket).await;
      assert_eq!(socket.take(), frame);
      socket.ack(event, true, "accepted");
    }
  };
  let frame = ClientMessage::Event(event.clone());
  let (observed, ()) = tokio::join!(
    last_value_from(relay.event(event.clone())),
    reply(frame.clone())
  );
  let (published, ()) = tokio::join!(relay.publish(event.clone()), reply(frame.clone()));
  let (configured, ()) = tokio::join!(
    relay.publish_with_options(event.clone(), Default::default()),
    reply(frame)
  );
  let (auth, ()) = tokio::join!(
    relay.auth(event.clone()),
    reply(ClientMessage::Auth(event.clone()))
  );
  for response in [observed, published, configured, auth] {
    let value = response.unwrap();
    assert_eq!(value.from, relay.url());
    assert!(value.ok);
    assert_eq!(value.message, "accepted");
  }
  assert_eq!(native.authenticated_as(), Some(event.pubkey));
  assert!(socket.empty());
}

#[tokio::test]
async fn relay_client_negentropy_and_sync_start_on_demand_and_cancel_on_drop() {
  let (socket, native) = FakeSocket::new();
  let relay = native.client();
  let filter = Filter::default();
  let rounds = relay.negentropy(Vec::<SyncPair>::new(), filter.clone(), Default::default());
  let sync = relay.sync(Vec::<Event>::new(), filter.clone(), Default::default());
  assert!(socket.empty());
  let mut rounds = rx::try_bounded(rounds, Capacity::new(1).unwrap());
  assert!(rounds.next().now_or_never().is_none());
  wait_for_frame(&socket).await;
  let (id, sent, _) = socket.open().unwrap();
  assert_eq!(sent, filter);
  drop(rounds);
  wait_for_frame(&socket).await;
  socket.close(&id);
  let mut sync = rx::try_bounded(sync, Capacity::new(1).unwrap());
  assert!(sync.next().now_or_never().is_none());
  wait_for_frame(&socket).await;
  let (id, sent, _) = socket.open().unwrap();
  assert_eq!(sent, filter);
  drop(sync);
  wait_for_frame(&socket).await;
  socket.close(&id);
  assert!(socket.empty());
}

struct Information;

#[async_trait::async_trait]
impl RelayInformationCache for Information {
  async fn get(&self, _: &str) -> Result<Option<serde_json::Value>, String> {
    Ok(Some(json!({"supported_nips":[1,11,45]})))
  }

  async fn set(&self, _: &str, _: &serde_json::Value, _: Duration) -> Result<(), String> {
    Err("read only".into())
  }
}

#[tokio::test]
async fn pooled_clients_and_groups_use_the_same_information_cache_before_first_lookup() {
  let (pool, driver) = RelayPool::new().unwrap();
  let url = "ws://127.0.0.1:1/";
  let original = pool.relay(url).unwrap();
  let client = original
    .clone()
    .with_information_cache(Arc::new(Information));
  let group = RelayGroup::from_clients(&pool, vec![client.clone()]).unwrap();
  let member = group.clients().unwrap().pop().unwrap();
  assert!(client.same_instance(&member));
  assert_eq!(member.get_supported().await, Some(vec![1, 11, 45]));
  assert_eq!(original.supported(), Some(vec![1, 11, 45]));
  assert_eq!(pool.relay(url).unwrap().information(), client.information());
  assert!(pool.shutdown());
  driver.await.unwrap();
}

#[tokio::test]
async fn relay_pool_client_preserves_identity_membership_and_exact_removal() {
  let options = RelayOptions {
    keep_alive: Duration::from_secs(8),
    ..Default::default()
  };
  let (pool, driver) =
    RelayPool::with_options(PoolConfig::default().with_relay_options(options.clone())).unwrap();
  let pool = pool
    .with_information_cache(Arc::new(Information))
    .with_liveness([crate::relay::RelayLiveness::default()]);
  let copy = pool.clone();
  assert_eq!(copy.pool_id(), pool.pool_id());
  assert_eq!(pool.liveness().len(), 1);
  let mut snapshots = rx::latest(pool.relays_observable());
  let mut added = rx::try_bounded(pool.added(), Capacity::new(2).unwrap());
  let mut removed = rx::try_bounded(pool.removed(), Capacity::new(2).unwrap());
  assert!(added.next().now_or_never().is_none());
  assert!(removed.next().now_or_never().is_none());
  assert!(snapshots.next().await.unwrap().is_empty());
  let url = "wss://relay.example.com/";
  let old = pool.relay("WSS://RELAY.example.com:443").unwrap();
  let id = RelayIdentity::try_new(url).unwrap();
  assert_eq!(old.url(), url);
  assert_eq!(old.options(), &options);
  assert_eq!(old.get_supported().await, Some(vec![1, 11, 45]));
  assert!(old.same_instance(&copy.relay(url).unwrap()));
  assert!(old.same_instance(&added.next().await.unwrap().unwrap()));
  assert!(old.same_instance(&snapshots.next().await.unwrap()[&id]));
  assert!(old.same_instance(&pool.relays()[&id]));
  assert_eq!(pool.remove_relay(&old, true), PoolRemoval::Removed);
  assert!(old.same_instance(&removed.next().await.unwrap().unwrap()));
  assert!(snapshots.next().await.unwrap().is_empty());
  let replacement = pool.relay(url).unwrap();
  assert!(!old.same_instance(&replacement));
  assert_eq!(pool.remove_relay(&old, true), PoolRemoval::NotPresent);
  assert!(replacement.same_instance(&added.next().await.unwrap().unwrap()));
  assert!(replacement.same_instance(&pool.relays()[&id]));
  assert!(matches!(
    last_value_from(old.request(Filter::default())).await,
    Err(ValueError::Source(RelayClientFailure {
      error: crate::relay::RelayClientError::Cancelled,
      ..
    }))
  ));
  assert!(pool.shutdown());
  driver.await.unwrap();
  let (direct, driver) = Relay::new(url).unwrap();
  let direct = direct.with_information_cache(Arc::new(Information));
  assert_eq!(direct.get_supported().await, Some(vec![1, 11, 45]));
  direct.close();
  driver.await.unwrap();
}
