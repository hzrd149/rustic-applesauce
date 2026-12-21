use super::*;

struct SlowApproval(ApprovalSignal);
#[async_trait]
impl Signer for SlowApproval {
  fn supports_nip44(&self) -> bool {
    true
  }
  async fn get_public_key(&self) -> Result<String, SignerError> {
    Ok(signer(1).public_key())
  }
  async fn sign_event(&self, template: EventTemplate) -> Result<Event, SignerError> {
    self.0.cancelled().await;
    signer(1).sign_event(template).await
  }
  async fn nip44_encrypt(&self, peer: &str, data: &str) -> Result<String, SignerError> {
    signer(1).nip44_encrypt(peer, data).await
  }
}

#[tokio::test(start_paused = true)]
async fn cordn_rejects_late_signatures_and_terminates_pending_requests_on_close() {
  let (ctx, pool, _, _) = fixture();
  let signal = ApprovalSignal::new();
  let mut options = options();
  options.signer = Arc::new(SlowApproval(signal.clone()));
  options.timeout_ms = Some(100);
  let service = create_cordn_coordinator(&ctx, options).unwrap();
  let pending = service.publish_key_package("id", "payload");
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  assert!(pending.await.is_err());
  signal.cancel();
  tokio::task::yield_now().await;
  assert!(pool.published.lock().is_empty());
  assert!(matches!(
    service.list_key_packages().await,
    Err(KehtoError::Closed)
  ));
  let service = create_cordn_coordinator(&ctx, super::options()).unwrap();
  let pending = service.list_key_packages();
  tokio::pin!(pending);
  assert!(pending.as_mut().now_or_never().is_none());
  service.close();
  assert!(pending.await.is_err());
  service.close();
  assert!(matches!(
    service.list_key_packages().await,
    Err(KehtoError::Closed)
  ));
}

#[tokio::test]
async fn cordn_rejects_malformed_result_sets_and_surfaces_top_level_rpc_errors() {
  let (ctx, pool, _, _) = fixture();
  let mut invalid = options();
  invalid.relays = vec!["wss://cvm.example.com/socket".into()];
  assert!(create_cordn_coordinator(&ctx, invalid).is_err());
  let c = create_cordn_coordinator(&ctx, options()).unwrap();
  let (_, task) = serve(
    &ctx,
    &pool,
    vec![
      json!({"structuredContent":{}}),
      json!({"structuredContent":{}}),
      json!({"structuredContent":{}}),
      json!({"structuredContent":{}}),
      json!({"error":{"message":"expired"}}),
    ],
  );
  assert_eq!(
    c.fetch_welcomes(&[]).await,
    Err(KehtoError::Invalid("Invalid Cordn welcomes"))
  );
  assert!(c.consume_key_package("key").await.is_err());
  assert!(c.post_message("group", "body").await.is_err());
  assert!(c.fetch_messages(&[]).await.is_err());
  assert_eq!(
    c.fetch_welcomes(&[]).await.unwrap_err().to_string(),
    "expired"
  );
  task.await.unwrap();
  assert_eq!(c.consume_key_package("key").await, Err(KehtoError::Closed));
  assert_eq!(
    c.post_message("group", "body").await,
    Err(KehtoError::Closed)
  );
  for (body, expected) in [
    (
      json!({"isError":true}),
      "Cordn coordinator rejected kp_list",
    ),
    (json!({"content":[]}), "Invalid Cordn kp_list response"),
    (json!({"error":{}}), "Cordn coordinator rejected request"),
  ] {
    let (ctx, pool, _, _) = fixture();
    let c = create_cordn_coordinator(&ctx, options()).unwrap();
    let (_, task) = serve(&ctx, &pool, vec![body]);
    assert_eq!(
      c.list_key_packages().await.unwrap_err().to_string(),
      expected
    );
    task.await.unwrap();
  }
}
