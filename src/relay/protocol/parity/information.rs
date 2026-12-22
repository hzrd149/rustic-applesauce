use super::*;
use crate::rx;
use crate::streams::Capacity;
use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct Cache {
  reads: Mutex<Vec<String>>,
  writes: Mutex<Vec<(String, Value, Duration)>>,
  stored: Option<Value>,
  fail: bool,
}

#[async_trait]
impl RelayInformationCache for Cache {
  async fn get(&self, key: &str) -> Result<Option<Value>, String> {
    self.reads.lock().push(key.to_owned());
    if self.fail {
      Err("read failure".into())
    } else {
      Ok(self.stored.clone())
    }
  }

  async fn set(&self, key: &str, value: &Value, ttl: Duration) -> Result<(), String> {
    self
      .writes
      .lock()
      .push((key.to_owned(), value.clone(), ttl));
    if self.fail {
      Err("write failure".into())
    } else {
      Ok(())
    }
  }
}

async fn document(status: &str, body: String) -> (String, tokio::task::JoinHandle<()>) {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/info", listener.local_addr().unwrap());
  let response = format!(
    "HTTP/1.1 {status}\r\ncontent-type: application/nostr+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
    body.len()
  );
  let server = tokio::spawn(async move {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
      request.push(socket.read_u8().await.unwrap());
    }
    let raw = String::from_utf8(request).unwrap().to_lowercase();
    assert!(raw.starts_with("get /info http/1.1"));
    assert!(raw.contains("accept: application/nostr+json"));
    let _ = socket.write_all(response.as_bytes()).await;
  });
  (url, server)
}

async fn read<T: Send + 'static>(source: rx::Rx<T>) -> T {
  rx::first_value_from(source).await.unwrap()
}

#[tokio::test]
async fn relay_information_is_shared_cached_and_projects_name_icon_limitations_and_supported_nips()
{
  let doc = json!({"name":"  Local relay  ","icon":"https://example.test/relay.ico","supported_nips":[1,45,"77",91],"limitation":{"max_message_length":1024}});
  let (url, server) = document("200 OK", doc.to_string()).await;
  let cache = Arc::new(Cache::default());
  let (_, relay) = pair();
  let relay = relay
    .with_url(url.clone())
    .with_information_cache(cache.clone());
  assert_eq!(relay.information(), None);
  assert_eq!(relay.supported(), None);
  assert!(cache.reads.lock().is_empty());
  let (info, nips, limits) = tokio::join!(
    relay.get_information(),
    relay.get_supported(),
    relay.get_limitations()
  );
  server.await.unwrap();
  assert_eq!(info, Some(doc.clone()));
  assert_eq!(nips, Some(vec![1, 45, 91]));
  assert_eq!(limits, Some(doc["limitation"].clone()));
  assert_eq!(relay.information(), info);
  assert_eq!(relay.supported(), nips);
  assert_eq!(read(relay.information_observable()).await, info);
  assert_eq!(read(relay.limitations_observable()).await, limits);
  assert_eq!(read(relay.supported_observable()).await, nips);
  assert_eq!(
    read(relay.icon_observable()).await,
    Some("https://example.test/relay.ico".to_owned())
  );
  let names = rx::bounded(relay.name_observable(), Capacity::new(4).unwrap())
    .collect::<Vec<_>>()
    .await;
  assert_eq!(
    names,
    [
      Ok(url.trim_start_matches("ws://").to_owned()),
      Ok("Local relay".to_owned())
    ]
  );
  assert_eq!(cache.reads.lock().as_slice(), std::slice::from_ref(&url));
  assert_eq!(
    *cache.writes.lock(),
    [(
      url,
      doc,
      Duration::from_millis(DEFAULT_INFORMATION_CACHE_MS)
    )]
  );
}

#[tokio::test]
async fn relay_information_cache_normalizes_keys_and_uses_native_nip91_without_wire_fallback() {
  let cache = Arc::new(Cache {
    stored: Some(json!({"name":" ","supported_nips":[91]})),
    ..Default::default()
  });
  let (wire, relay) = pair();
  let relay = relay
    .with_url("wss://LOCAL.test")
    .with_information_cache(cache.clone());
  assert_eq!(relay.get_supported().await, Some(vec![91]));
  assert_eq!(*cache.reads.lock(), [URL]);
  assert!(cache.writes.lock().is_empty());
  assert_eq!(
    read(relay.icon_observable()).await,
    Some("https://local.test/favicon.ico".into())
  );
  let names = rx::bounded(relay.name_observable(), Capacity::new(4).unwrap())
    .collect::<Vec<_>>()
    .await;
  assert_eq!(names, [Ok("LOCAL.test".to_owned())]);
  let mut stream = relay
    .raw_req(
      vec![
        filter(json!({"&t":["x","y"]})),
        filter(json!({"search":"query"})),
      ],
      Some("native".into()),
    )
    .activate();
  item(&mut stream).await;
  assert_eq!(
    wire.values(),
    [json!(["REQ","native",{"&t":["x","y"]},{"search":"query"}])]
  );
}

#[tokio::test]
async fn relay_information_ignores_cache_errors_and_skips_caching_when_ttl_is_zero() {
  for ttl in [0, 42] {
    let doc = json!({"supported_nips":"bad"});
    let (url, server) = document("200 OK", doc.to_string()).await;
    let cache = Arc::new(Cache {
      fail: true,
      ..Default::default()
    });
    let (_, relay) = pair();
    let relay = relay
      .with_url(url.clone())
      .with_runtime_options(RelayOptions {
        information_cache_ms: ttl,
        ..Default::default()
      })
      .with_information_cache(cache.clone());
    assert_eq!(relay.get_information().await, Some(doc.clone()));
    assert_eq!(relay.get_supported().await, None);
    assert_eq!(relay.get_limitations().await, None);
    server.await.unwrap();
    if ttl > 0 {
      assert_eq!(
        *cache.writes.lock(),
        [(url, doc, Duration::from_millis(ttl))]
      );
    } else {
      assert!(cache.reads.lock().is_empty());
      assert!(cache.writes.lock().is_empty());
    }
  }
}

#[tokio::test]
async fn relay_information_rejects_bad_urls_http_errors_and_oversized_bodies_without_caching() {
  for url in [
    "not a url",
    "file:///tmp/test",
    "ws://user@example.test",
    "https://:password@example.test",
  ] {
    assert_eq!(TestRelay::fetch_information_document(url).await, None);
  }
  for (status, body) in [
    ("200 OK", "bad".to_owned()),
    ("200 OK", "[]".to_owned()),
    ("500 Error", "{}".to_owned()),
    ("200 OK", " ".repeat(1024 * 1024 + 1)),
  ] {
    let (url, server) = document(status, body).await;
    let cache = Arc::new(Cache::default());
    let (_, relay) = pair();
    let relay = relay.with_url(url).with_information_cache(cache.clone());
    assert_eq!(relay.get_information().await, None);
    assert!(cache.writes.lock().is_empty());
    server.await.unwrap();
  }
  let (_, relay) = pair();
  let relay = relay.with_url("invalid");
  assert_eq!(relay.get_information().await, None);
  assert_eq!(read(relay.icon_observable()).await, None);
  assert_eq!(read(relay.name_observable()).await, "invalid");
}

#[tokio::test]
async fn relay_information_handles_unsupported_fields_and_disconnected_http_requests() {
  let (_, relay) = pair();
  let cache = Cache {
    stored: Some(json!({"icon":false})),
    ..Default::default()
  };
  let relay = relay.with_information_cache(Arc::new(cache));
  assert_eq!(relay.get_supported().await, None);
  assert_eq!(
    read(relay.icon_observable()).await,
    Some("https://local.test/favicon.ico".into())
  );
  let (_, relay) = pair();
  let relay = relay.with_url("invalid");
  assert_eq!(relay.get_limitations().await, None);
  assert_eq!(relay.get_supported().await, None);
  assert_eq!(read(relay.limitations_observable()).await, None);
  assert_eq!(
    TestRelay::fetch_information_using(
      "ws://127.0.0.1/",
      reqwest::Client::builder().user_agent("bad\nname")
    )
    .await,
    None
  );
  for partial in [true, false] {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
      let (mut client, _) = listener.accept().await.unwrap();
      if partial {
        let mut request = [0; 512];
        assert!(client.read(&mut request).await.unwrap() > 0);
        client
          .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 500\r\n\r\n{}")
          .await
          .unwrap();
      }
    });
    assert_eq!(TestRelay::fetch_information_document(&url).await, None);
    server.await.unwrap();
  }
}

#[tokio::test]
async fn relay_information_uses_fresh_shared_cache_entries_and_refetches_after_expiry() {
  struct ExpiringCache {
    now: AtomicUsize,
    entry: Mutex<(usize, Value)>,
  }
  #[async_trait]
  impl RelayInformationCache for ExpiringCache {
    async fn get(&self, _key: &str) -> Result<Option<Value>, String> {
      let entry = self.entry.lock();
      Ok((self.now.load(Ordering::SeqCst) < entry.0).then(|| entry.1.clone()))
    }
    async fn set(&self, _key: &str, value: &Value, ttl: Duration) -> Result<(), String> {
      *self.entry.lock() = (
        self.now.load(Ordering::SeqCst) + ttl.as_millis() as usize,
        value.clone(),
      );
      Ok(())
    }
  }
  let cache = Arc::new(ExpiringCache {
    now: AtomicUsize::new(1099),
    entry: Mutex::new((1100, json!({"name":"cached"}))),
  });
  let (url, server) = document("200 OK", json!({"name":"refreshed"}).to_string()).await;
  let (_, relay) = pair();
  let configured = relay.with_url(url).with_information_cache(cache.clone());
  let open = || {
    configured.clone().with_runtime_options(RelayOptions {
      information_cache_ms: 100,
      ..Default::default()
    })
  };
  let first = open();
  assert_eq!(
    first.get_information().await,
    Some(json!({"name":"cached"}))
  );
  assert!(!server.is_finished());
  cache.now.store(1101, Ordering::SeqCst);
  assert_eq!(
    open().get_information().await,
    Some(json!({"name":"refreshed"}))
  );
  server.await.unwrap();
  assert_eq!(cache.entry.lock().0, 1201);
  assert_eq!(
    open().get_information().await,
    Some(json!({"name":"refreshed"}))
  );
  assert_eq!(
    first.get_information().await,
    Some(json!({"name":"cached"}))
  );
}
