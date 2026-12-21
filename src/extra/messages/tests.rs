use super::*;
use crate::factory::EventTemplate;
use crate::relay::protocol::{RelayAuthOptions, RelayStatus};
use crate::relay::{RelayPool, WebSocketRelayFactory};
use crate::rx::{self, ObservableExt, Observer, Rx};
use crate::signers::{PrivateKeySigner, Signer};
use crate::{Event, Filter};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

pub(crate) fn signer(id: u8) -> Arc<PrivateKeySigner> {
  Arc::new(PrivateKeySigner::from_bytes(&[id; 32]).unwrap())
}

pub(crate) async fn signed(
  id: u8,
  kind: u64,
  t: u64,
  content: &str,
  tags: Vec<Vec<String>>,
) -> Event {
  signer(id)
    .sign_event(EventTemplate {
      kind,
      content: content.into(),
      created_at: t,
      tags,
    })
    .await
    .unwrap()
}

#[derive(Default)]
pub(crate) struct Read {
  pub relays: Vec<String>,
  pub filters: Vec<Filter>,
  pub live: bool,
}

pub(crate) struct FakePool {
  pub history: Mutex<Vec<Event>>,
  pub reads: Mutex<Vec<Read>>,
  pub sent: Mutex<Vec<(Vec<String>, Event)>>,
  pub answers: Mutex<VecDeque<Result<(), MessageError>>>,
  pub failures: Mutex<VecDeque<MessageError>>,
  pub updates: broadcast::Sender<Event>,
}

impl Default for FakePool {
  fn default() -> Self {
    Self {
      history: Mutex::default(),
      reads: Mutex::default(),
      sent: Mutex::default(),
      answers: Mutex::default(),
      failures: Mutex::default(),
      updates: broadcast::channel(64).0,
    }
  }
}

impl FakePool {
  fn read(&self, relays: Vec<String>, filters: Vec<Filter>, live: bool) -> Rx<Event, MessageError> {
    let events = self
      .history
      .lock()
      .iter()
      .filter(|e| filters.iter().any(|f| f.matches(e)))
      .cloned()
      .collect::<Vec<_>>();
    self.reads.lock().push(Read {
      relays,
      filters: filters.clone(),
      live,
    });
    let failure = self.failures.lock().pop_front();
    let updates = self.updates.clone();
    rx::try_cold(move || {
      let initial = events.clone();
      let failure = failure.clone();
      let filters = filters.clone();
      let mut changes = updates.subscribe();
      async_stream::stream! {
        if let Some(error)=failure{yield Err(error);return;}
        for event in initial{yield Ok(event);}
        if live{
          loop {
            match changes.recv().await{
              Ok(event) if filters.iter().any(|f|f.matches(&event))=>yield Ok(event),
              Ok(_)=>{},
              Err(broadcast::error::RecvError::Lagged(n))=>yield Err(MessageError::Lagged(n)),
              Err(broadcast::error::RecvError::Closed)=>break,
            }
          }
        }
      }
    })
  }
}
#[async_trait]
impl MessagePool for FakePool {
  fn request(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.read(relays, filters, false)
  }
  fn subscription(&self, relays: Vec<String>, filters: Vec<Filter>) -> Rx<Event, MessageError> {
    self.read(relays, filters, true)
  }
  async fn publish(&self, relays: Vec<String>, event: Event) -> Result<(), MessageError> {
    self.sent.lock().push((relays, event));
    self.answers.lock().pop_front().unwrap_or(Ok(()))
  }
}

#[tokio::test]
async fn mock_pool_supports_minimal_hosts_and_bounded_delivery_failures() {
  let pool = FakePool::default();
  let urls = vec!["wss://read.test/".to_owned()];
  assert!(pool.relay_status(&urls[0]).is_none());
  assert_eq!(
    pool
      .authenticate(&urls[0], signer(1), CancellationToken::new())
      .await,
    Err(MessageError::NoAuthRequest)
  );
  let event = signed(1, 1, 1, "Hello", vec![]).await;
  pool
    .publish_with_auth(urls.clone(), event.clone(), RelayAuthOptions::default())
    .await
    .unwrap();
  assert_eq!(pool.sent.lock()[0].1, event);
  for live in [false, true] {
    let source = pool.read_with_auth(
      urls.clone(),
      vec![Filter::default()],
      live,
      Default::default(),
    );
    let mut stream = incoming(source);
    if live {
      let (message, _) = tokio::join!(biased;stream.next(),async{
        while pool.updates.receiver_count()==0 {tokio::task::yield_now().await;}
        pool.updates.send(event.clone()).unwrap();
      });
      assert_eq!(message.unwrap().unwrap(), event);
    } else {
      assert!(stream.next().await.is_none());
    }
  }
  let reads = pool.reads.lock();
  assert!(reads[1].live);
  assert_eq!(reads[0].relays, urls);
  assert_eq!(reads[0].filters, [Filter::default()]);
  assert_eq!(
    MessageError::from(rx::DeliveryError::Lagged { missed: 4 }),
    MessageError::Lagged(4)
  );
  assert_eq!(
    MessageError::from(rx::DeliveryError::Source(MessageError::Rejected)),
    MessageError::Rejected
  );
  assert_eq!(
    as_loader_error(MessageError::Lagged(2)),
    crate::loaders::LoaderError::Request(MessageError::Lagged(2).to_string())
  );
  assert_eq!(
    MessageError::from(rx::ValueError::Empty),
    MessageError::Cancelled
  );
}

async fn websocket_relay(reply: Event) -> (String, tokio::task::JoinHandle<()>) {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let task = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = tokio_tungstenite::accept_async(stream).await.unwrap();
    stream
      .send(json!(["AUTH", "challenge"]).to_string().into())
      .await
      .unwrap();
    let mut signed = 0;
    while let Some(Ok(message)) = stream.next().await {
      if !message.is_text() {
        continue;
      }
      let cmd: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
      let answer = match cmd[0].as_str().unwrap() {
        "REQ" => {
          stream
            .send(json!(["EVENT", cmd[1], reply]).to_string().into())
            .await
            .unwrap();
          json!(["EOSE", cmd[1]])
        }
        "EVENT" => json!(["OK", cmd[1]["id"], cmd[1]["content"] != "reject", "test"]),
        "AUTH" => {
          signed += 1;
          assert_eq!(cmd[1]["tags"][1][1], "challenge");
          json!(["OK", cmd[1]["id"], signed >= 2, "test"])
        }
        _ => continue,
      };
      if stream.send(answer.to_string().into()).await.is_err() {
        break;
      }
    }
  });
  (url, task)
}

#[tokio::test]
async fn message_pool_runs_finite_and_live_queries_publications_and_nip42_on_a_local_socket() {
  let event = signed(1, 1, 1, "hello", vec![]).await;
  let (url, server) = websocket_relay(event.clone()).await;
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, Default::default()).unwrap();
  let task = tokio::spawn(driver);
  let methods = MessagePool::sync_methods(Arc::new(pool.clone()), &crate::store::EventStore::new());
  assert!(methods.sync.is_some());
  let host = &pool as &dyn MessagePool;
  let urls = vec![url.clone()];
  let mut statuses = rx::latest(host.relay_status(&url).unwrap());
  let first: RelayStatus = statuses.next().await.unwrap();
  assert_eq!(first.url, url);
  let mut live = incoming(host.subscription(urls.clone(), vec![Filter::default()]));
  assert_eq!(live.next().await.unwrap().unwrap(), event);
  let events = incoming(host.request(urls.clone(), vec![Filter::default()]))
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(events, std::slice::from_ref(&event));
  let all = incoming(host.request_all(urls.clone(), vec![Filter::default()]))
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
  assert_eq!(all, events);
  let fake = FakePool::default();
  assert!(
    incoming(fake.request_all(vec![], vec![]))
      .next()
      .await
      .is_none()
  );
  host.publish(urls.clone(), event.clone()).await.unwrap();
  assert_eq!(
    host
      .publish(urls.clone(), signed(1, 1, 2, "reject", vec![]).await)
      .await,
    Err(MessageError::Rejected)
  );
  for (i, expected) in [Err(MessageError::Rejected), Ok(())]
    .into_iter()
    .enumerate()
  {
    assert_eq!(
      host
        .authenticate(&url, signer(2 + i as u8), CancellationToken::new())
        .await,
      expected
    );
  }
  let stop = CancellationToken::new();
  stop.cancel();
  assert!(host.authenticate(&url, signer(4), stop).await.is_err());
  assert!(
    host
      .authenticate("!", signer(4), CancellationToken::new())
      .await
      .is_err()
  );
  assert!(host.relay_status("!").is_none());
  let failure = host
    .publish(vec!["!".into()], event.clone())
    .await
    .unwrap_err();
  assert_eq!(failure, failure.clone());
  let invalid = host.request(vec!["!".into()], vec![Filter::default()]);
  assert!(incoming(invalid).next().await.unwrap().is_err());
  drop(live);
  pool.shutdown();
  task.await.unwrap().unwrap();
  server.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn relay_fallback_keeps_following_changes_and_releases_on_drop() {
  let mut source = rx::Subject::<Option<String>, MessageError>::shared();
  let fallback = "initial".to_string();
  let values = with_fallback(
    source.clone().into_cloneable_boxed(),
    fallback.clone(),
    Duration::from_secs(1),
  );
  let mut stream = rx::bounded(values, crate::streams::Capacity::new(4).unwrap());
  assert_eq!(stream.next().await.unwrap().unwrap(), fallback);
  let _ = source.on_next(Some("first".into()));
  let _ = source.on_next(Some("second".into()));
  for label in ["first", "second"] {
    assert_eq!(stream.next().await.unwrap().unwrap(), label);
  }
  let _ = source.on_next(None);
  assert_eq!(stream.next().await.unwrap().unwrap(), fallback);
  drop(stream);
  let ending =
    rx::try_cold(|| futures_util::stream::iter([Err::<Option<String>, _>(MessageError::Relay)]));
  let mut stream = rx::latest(with_fallback(
    ending,
    fallback.clone(),
    Duration::from_secs(1),
  ));
  assert_eq!(stream.next().await, Some(fallback.clone()));
  assert_eq!(stream.next().await, None);
  let mut stream = rx::latest(with_fallback(
    rx::of(None),
    fallback.clone(),
    Duration::from_secs(1),
  ));
  assert_eq!(stream.next().await, Some(fallback));
  assert_eq!(stream.next().await, None);
}

#[tokio::test]
async fn paging_includes_every_boundary_tie_and_handles_bounded_and_invalid_windows() {
  let mut events = Vec::new();
  for created_at in [30, 20, 20, 10, 10, 10, 0] {
    events.push(signed(1, 1, created_at, &events.len().to_string(), vec![]).await);
  }
  for (since, until, expected) in [
    (None, None, vec![30, 20, 20, 10, 10, 10, 0]),
    (Some(10), Some(20), vec![20, 20, 10, 10, 10]),
    (Some(11), None, vec![30, 20, 20]),
    (None, Some(0), vec![0]),
    (Some(100), Some(99), vec![]),
  ] {
    let source = events.clone();
    let page = page_timeline(
      vec![Filter::default()],
      move |filters| {
        let filter = &filters[0];
        let matched = source
          .iter()
          .filter(|e| filter.matches(e))
          .take(filter.limit.unwrap_or(usize::MAX))
          .cloned()
          .collect();
        std::future::ready(Ok(matched))
      },
      TimelinePageOptions {
        since,
        until,
        page_size: 3,
      },
    );
    assert_eq!(
      page
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .map(|item| item.created_at)
        .collect::<Vec<_>>(),
      expected
    );
  }
  for mode in [0, 1, 2] {
    let item = events[0].clone();
    let page = page_timeline(
      vec![Filter::default()],
      move |filters| {
        std::future::ready(if mode == 0 || mode == 1 && filters[0].limit.is_none() {
          Err(MessageError::Storage)
        } else {
          Ok(vec![item.clone()])
        })
      },
      TimelinePageOptions {
        since: None,
        until: Some(10),
        page_size: 2,
      },
    );
    assert!(page.try_collect::<Vec<_>>().await.is_err());
  }
}

#[tokio::test]
async fn cancelled_messages_never_subscribe_or_forward_synchronous_values_or_errors() {
  use crate::rx::Termination;
  let closed = CancellationToken::new();
  closed.cancel();
  let deferred =
    rx::defer(|| -> Rx<i32, &'static str> { panic!("cancelled source was subscribed") });
  for source in [
    rx::of(1).with_error_type().into_cloneable_boxed(),
    rx::throw_error("late"),
    deferred,
  ] {
    let end = Arc::new(Mutex::new(None));
    let report = end.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let values = seen.clone();
    let _hold = until_cancelled(source, closed.clone()).subscribe_with_callback(
      move |v| values.lock().push(v),
      move |status| *report.lock() = Some(status),
    );
    assert!(seen.lock().is_empty());
    assert_eq!(*end.lock(), Some(Termination::Completed));
  }
  for next in [true, false] {
    let signal = CancellationToken::new();
    let mut source = rx::Subject::<u32, &str>::shared();
    let values = Arc::new(Mutex::new(Vec::new()));
    let output = values.clone();
    let end = Arc::new(Mutex::new(None));
    let report = end.clone();
    let _hold = until_cancelled(source.clone().into_cloneable_boxed(), signal.clone())
      .subscribe_with_callback(
        move |v| {
          output.lock().push(v);
        },
        move |status| *report.lock() = Some(status),
      );
    let _ = source.on_next(1);
    signal.cancel();
    if next {
      let _ = source.on_next(2);
    }
    source.on_termination(Termination::Error("late"));
    assert_eq!(*values.lock(), [1]);
    assert_eq!(*end.lock(), Some(Termination::Completed));
  }
  assert_eq!(
    rx::first_value_from(until_cancelled(
      rx::throw_error::<u32, _>("active"),
      CancellationToken::new()
    ))
    .await,
    Err(rx::ValueError::Source("active"))
  );
  let signal = CancellationToken::new();
  let mut pending = rx::latest(until_cancelled(rx::never::<()>(), signal.clone()));
  assert!(futures_util::poll!(pending.next()).is_pending());
  signal.cancel();
  assert!(pending.next().await.is_none());
}

#[tokio::test]
async fn disposed_conversations_do_not_replay_or_hydrate_last_messages() {
  let mut options = LegacyInboxReceiverOptions::new(
    signer(1).public_key(),
    crate::store::EventStore::new(),
    Arc::new(FakePool::default()),
  );
  options.cache_request = Some(Arc::new(|_| panic!("disposed cache lookup")));
  let receiver = LegacyConversationReceiver::new(LegacyConversationReceiverOptions {
    correspondent: signer(2).public_key(),
    inbox: options,
  })
  .unwrap();
  let pending = receiver.last_message();
  receiver.dispose();
  for source in [pending, receiver.last_message()] {
    assert_eq!(
      rx::first_value_from(source).await,
      Err(rx::ValueError::Empty)
    );
  }
}

#[tokio::test]
async fn synchronous_hydration_applies_every_event_even_for_large_batches() {
  let event = signed(1, 1, 1, "bulk", vec![]).await;
  let cache: crate::loaders::CacheRequest = Arc::new(move |_| {
    crate::loaders::values(vec![
      crate::loaders::CacheEmission::Event(event.clone());
      10_000
    ])
  });
  let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let seen = count.clone();
  cache_events(&cache, vec![Filter::default()], Duration::from_secs(5))
    .map(move |_| {
      seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    })
    .last()
    .into_try_future()
    .await
    .unwrap();
  assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 10_000);
}

#[tokio::test(start_paused = true)]
async fn relay_fallback_listens_synchronously_and_abandons_an_obsolete_timer() {
  let mut source = rx::Subject::<Option<u32>, MessageError>::shared();
  let values = Arc::new(Mutex::new(Vec::new()));
  let seen = values.clone();
  let subscription = with_fallback(
    source.clone().into_cloneable_boxed(),
    0,
    Duration::from_secs(2),
  )
  .subscribe_with_callback(move |v| seen.lock().push(v), drop);
  let _ = source.on_next(Some(7));
  assert_eq!(*values.lock(), [7]);
  tokio::time::sleep(Duration::from_secs(3)).await;
  assert_eq!(*values.lock(), [7]);
  let _ = source.on_next(None);
  let _ = source.on_next(Some(8));
  let _ = source.on_next(None);
  tokio::time::sleep(Duration::from_secs(3)).await;
  assert_eq!(*values.lock(), [7, 8, 0]);
  let _ = source.on_next(None);
  drop(subscription);
  let _ = source.on_next(Some(9));
  tokio::time::sleep(Duration::from_secs(3)).await;
  assert_eq!(*values.lock(), [7, 8, 0]);
}

#[tokio::test]
async fn stopped_clients_ignore_late_cache_events_and_unsubscribe_from_relays() {
  use crate::loaders::{CacheEmission, CacheRequest, LoaderError};
  use crate::store::EventStore;
  use std::sync::atomic::{AtomicUsize, Ordering};
  let event = signed(
    2,
    4,
    1,
    "late cache",
    vec![vec!["p".into(), signer(1).public_key()]],
  )
  .await;
  for legacy in [true, false] {
    let store = EventStore::new();
    let pool = Arc::new(FakePool::default());
    let mut source = rx::Subject::<CacheEmission, LoaderError>::shared();
    let events = source.clone();
    let started = Arc::new(AtomicUsize::new(0));
    let calls = started.clone();
    let cache: CacheRequest = Arc::new(move |_| {
      calls.fetch_add(1, Ordering::Relaxed);
      events.clone().into_cloneable_boxed()
    });
    let _hold = if legacy {
      let mut options =
        LegacyMessagesClientOptions::new(signer(1).public_key(), store.clone(), pool.clone());
      options.cache_request = Some(cache);
      options.fallback_relays = vec!["wss://fallback.test/".into()];
      let client = LegacyMessagesClient::new(options).unwrap();
      client.start().unwrap();
      client.stop();
      (Some(client), None)
    } else {
      let mut options =
        WrappedMessagesClientOptions::new(signer(1).public_key(), store.clone(), pool.clone());
      options.cache_request = Some(cache);
      options.relays = Some(vec!["wss://fallback.test/".into()]);
      let client = WrappedMessagesClient::new(options).unwrap();
      client.start().await.unwrap();
      client.stop();
      (None, Some(client))
    };
    assert!(started.load(Ordering::Relaxed) > 0);
    let _ = source.on_next(CacheEmission::Event(event.clone()));
    source.on_termination(rx::Termination::Completed);
    for _ in 0..5 {
      tokio::task::yield_now().await;
    }
    assert!(!store.has_event(&event.id));
    assert_eq!(pool.updates.receiver_count(), 0);
  }
}

#[tokio::test]
async fn synchronous_start_can_reenter_stop_and_start_without_losing_the_new_subscription() {
  let control = Arc::new(ReceiverControl::new(false));
  let background = Arc::new(Mutex::new(None));
  let mut subject = rx::Subject::<u32>::shared();
  let active = subject.clone();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let values = seen.clone();
  let scope = control.clone();
  let other = background.clone();
  let source = rx::defer(move || {
    scope.stop(&other);
    let values = values.clone();
    scope
      .start(
        &other,
        active
          .clone()
          .map(move |value| values.lock().push(value))
          .into_cloneable_boxed(),
      )
      .unwrap();
    rx::empty::<()>()
  });
  control.start(&background, source).unwrap();
  let _ = subject.on_next(1);
  assert_eq!(*seen.lock(), [1]);
  control.stop(&background);
  let _ = subject.on_next(2);
  assert_eq!(*seen.lock(), [1]);
}

#[tokio::test]
async fn wrapped_cache_errors_keep_the_live_mailbox_running_and_report_bad_ciphertext() {
  let pool = Arc::new(FakePool::default());
  let mut options = WrappedMessagesClientOptions::new(
    signer(1).public_key(),
    crate::store::EventStore::new(),
    pool.clone(),
  );
  options.signer = Some(signer(1));
  options.cache_request = Some(Arc::new(|_| {
    rx::throw_error(crate::loaders::LoaderError::Request(
      "storage offline".into(),
    ))
  }));
  options.relays = Some(vec!["wss://fallback.test/".into()]);
  let client = WrappedMessagesClient::new(options).unwrap();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let reported = errors.clone();
  let _hold = client
    .errors()
    .subscribe_with_callback(move |failure| reported.lock().push(failure), drop);
  client.start().await.unwrap();
  tokio::time::timeout(Duration::from_secs(2), async {
    while pool.updates.receiver_count() == 0 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  assert!(
    errors
      .lock()
      .iter()
      .any(|e| e.operation == MessageClientOperation::Restore)
  );
  let invalid = signed(
    2,
    1059,
    crate::helpers::unix_now(),
    "bad",
    vec![vec!["p".into(), signer(1).public_key()]],
  )
  .await;
  client.event_store().add(invalid.clone());
  assert!(
    client
      .unlock(Some(&invalid), Default::default())
      .await
      .is_err()
  );
  assert!(
    errors
      .lock()
      .iter()
      .any(|e| e.operation == MessageClientOperation::Decrypt
        && e.event_id.as_ref() == Some(&invalid.id))
  );
  client.dispose();
}

#[tokio::test]
async fn state_observers_replay_the_latest_snapshot_before_subscribe_returns() {
  let (sender, _) = tokio::sync::watch::channel(0);
  let stream = observe(&sender);
  sender.send_replace(1);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let out = seen.clone();
  let _lifetime = stream.subscribe_with_callback(move |value| out.lock().push(value), drop);
  assert_eq!(*seen.lock(), [1]);
  sender.send_replace(2);
  tokio::time::timeout(Duration::from_secs(3), async {
    while seen.lock().len() < 2 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  assert_eq!(*seen.lock(), [1, 2]);
}
