use super::*;
use crate::common::helpers::{
  parse_nostr_web_token_authorization_header, parse_nostr_web_token_claims,
};
use crate::extra::test_http::{response, server};
use crate::signers::{PrivateKeySigner, verify_event};
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountingSigner {
  inner: PrivateKeySigner,
  calls: AtomicUsize,
  decline_once: bool,
}

impl CountingSigner {
  fn new(decline_once: bool) -> Arc<Self> {
    Arc::new(Self {
      inner: PrivateKeySigner::new(),
      calls: AtomicUsize::new(0),
      decline_once,
    })
  }
}

#[async_trait::async_trait]
impl Signer for CountingSigner {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    self.inner.get_public_key().await
  }
  async fn sign_event(&self, event: EventTemplate) -> Result<crate::Event, SignerError> {
    let n = self.calls.fetch_add(1, Ordering::Relaxed);
    tokio::task::yield_now().await;
    if n == 0 && self.decline_once {
      return Err(SignerError::Rejected);
    }
    self.inner.sign_event(event).await
  }
}

#[tokio::test]
async fn ranking_search_sorts_by_rank_and_caches_capabilities_and_distinct_queries() {
  assert_eq!(
    OpenRanking::default().provider(),
    DEFAULT_OPEN_RANKING_PROVIDER
  );
  let discovery = response(
    200,
    br#"{"/stats/pubkey":[{"id":"friends","name":"Friends","pov":true,"description":"foaf"}]}"#,
  );
  let search = response(
    200,
    br#"{"results":[{"pubkey":"a","rank":0},{"pubkey":"b","rank":1.5,"ignored":true}]}"#,
  );
  let (base, task) = server(vec![
    discovery,
    search.clone(),
    search.clone(),
    search,
    response(200, br#"{"pubkey":"b","rank":1.5,"hops":2}"#),
  ])
  .await;
  let signer = CountingSigner::new(false);
  let api = OpenRanking::new(
    &format!("{base}///"),
    OpenRankingOptions {
      signer: Some(signer.clone()),
      ..Default::default()
    },
  );
  assert_eq!(api.provider(), base);
  let caps = api.discover().await.unwrap();
  assert_eq!(caps["/stats/pubkey"][0].id, "friends");
  assert_eq!(caps, api.discover().await.unwrap());
  let opts = OpenRankingRequestOptions {
    algorithm: Some("friends".into()),
    pov: Some("owner".into()),
  };
  let results = api.user_search("one", None, opts.clone()).await.unwrap();
  assert_eq!(results[0].pubkey, "b");
  assert_eq!(results[1].rank, 0.);
  assert_eq!(
    api
      .user_search("one", Some(10), opts.clone())
      .await
      .unwrap(),
    results
  );
  api
    .search_cache
    .lock()
    .peek_mut(&("one".into(), 10, opts.clone()))
    .unwrap()
    .0 = Instant::now();
  api.user_search("one", None, opts.clone()).await.unwrap();
  api
    .user_search("one", None, Default::default())
    .await
    .unwrap();
  api.set_signer(None);
  let stats = api
    .stats(
      "b",
      OpenRankingRequestOptions {
        algorithm: Some(String::new()),
        pov: None,
      },
    )
    .await
    .unwrap();
  assert_eq!(stats.hops, Some(2));
  assert_eq!(signer.calls.load(Ordering::Relaxed), 1);
  let requests = task.await.unwrap();
  let body = |i: usize| {
    serde_json::from_str::<serde_json::Value>(requests[i].split_once("\r\n\r\n").unwrap().1)
      .unwrap()
  };
  assert!(requests[0].starts_with("GET /.well-known/open-ranking.json HTTP/"));
  assert!(!requests[0].contains("authorization:"));
  assert!(requests[1].starts_with("POST /search/pubkeys HTTP/"));
  assert_eq!(
    body(1),
    serde_json::json!({"query":"one","limit":10,"algorithm":"friends","pov":"owner"})
  );
  assert_eq!(body(3), serde_json::json!({"query":"one","limit":10}));
  assert!(requests[4].starts_with("POST /stats/pubkey HTTP/"));
  assert_eq!(body(4), serde_json::json!({"pubkey":"b"}));
  assert!(!requests[4].contains("authorization:"));
  let header = requests[1]
    .lines()
    .find_map(|line| line.strip_prefix("authorization: "))
    .unwrap();
  let event = parse_nostr_web_token_authorization_header(header).unwrap();
  assert!(verify_event(&event));
  assert_eq!(event.content, "Open Ranking request");
  let claims = parse_nostr_web_token_claims(&event).unwrap();
  assert_eq!(claims.issuer, signer.get_public_key().await.unwrap());
  assert_eq!(claims.audiences, [base]);
  assert_eq!(claims.expiration, Some(claims.issued_at + 300));
}

#[tokio::test]
async fn ranking_shares_inflight_prompts_and_retries_rejections_and_expired_tokens() {
  let signer = CountingSigner::new(true);
  let api = OpenRanking::default();
  api.set_signer(Some(signer.clone()));
  let (a, b) = tokio::join!(api.authorization(100), api.authorization(100));
  assert_eq!(a, b);
  assert_eq!(a, Err(OpenRankingError::Signer(SignerError::Rejected)));
  let (c, d) = tokio::join!(api.authorization(101), api.authorization(101));
  assert_eq!(c, d);
  assert_eq!(c, api.authorization(390).await);
  assert_ne!(c, api.authorization(391).await);
  assert_eq!(signer.calls.load(Ordering::Relaxed), 3);
  api.set_signer(Some(CountingSigner::new(true)));
  assert_eq!(
    api.stats("key", Default::default()).await.err(),
    Some(OpenRankingError::Signer(SignerError::Rejected))
  );
}

#[tokio::test]
async fn ranking_reports_declines_invalid_json_and_bounded_http_failures() {
  let (base, task) = server(vec![
    response(400, b""),
    response(401, b""),
    response(200, b"{}"),
    response(200, b"1"),
    response(200, b"abc"),
    b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nbad".to_vec(),
  ])
  .await;
  let api = OpenRanking::new(&base, Default::default());
  for _ in 0..2 {
    assert_eq!(
      api.discover().await.err(),
      Some(OpenRankingError::Request {
        status: 400,
        reason: "testing".into()
      })
    );
  }
  assert_eq!(
    api.user_search("q", None, Default::default()).await.err(),
    Some(OpenRankingError::Request {
      status: 401,
      reason: "testing".into()
    })
  );
  assert_eq!(
    api.user_search("q", None, Default::default()).await.err(),
    Some(OpenRankingError::InvalidResponse)
  );
  assert_eq!(
    api.stats("key", Default::default()).await.err(),
    Some(OpenRankingError::InvalidResponse)
  );
  assert_eq!(
    send(api.http.get(&base), 1).await,
    Err(OpenRankingError::ResponseTooLarge)
  );
  assert_eq!(
    send(api.http.get(&base), 30).await,
    Err(OpenRankingError::Transport)
  );
  assert_eq!(
    send(api.http.get("bad url"), 30).await,
    Err(OpenRankingError::Transport)
  );
  assert_eq!(task.await.unwrap().len(), 6);
}
