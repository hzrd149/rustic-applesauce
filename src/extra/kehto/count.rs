use super::*;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct CountResult {
  pub count: u64,
  pub approximate: bool,
  pub relays: Vec<String>,
}

#[derive(Clone)]
pub struct KehtoCountOptions {
  context: KehtoContext,
  pub pubkey: Rx<Option<String>>,
}

pub fn create_count_options(context: &KehtoContext) -> KehtoCountOptions {
  KehtoCountOptions {
    context: context.clone(),
    pubkey: context
      .account
      .clone()
      .map(|account| account.map(|a| a.pubkey))
      .into_cloneable_boxed(),
  }
}
pub use create_count_options as create_kehto_count_service;

impl KehtoCountOptions {
  pub fn is_filter_supported(&self, filter: &Filter) -> bool {
    filter != &Filter::default()
  }

  pub async fn plan_count(&self, filters: &[Filter]) -> KehtoResult<Vec<String>> {
    let context = &self.context;
    let settings = self
      .pubkey
      .clone()
      .combine_latest(context.fallback_relays.clone())
      .combine_latest(relay_selection(context))
      .into_cloneable_boxed();
    let ((owner, defaults), selection) = first(settings, context.timeout).await?;
    Ok(select_read_relays(
      &context.event_store,
      filters,
      owner.as_deref(),
      &defaults,
      &selection,
    ))
  }

  pub async fn count(
    &self,
    filters: Vec<Filter>,
    planned_relays: Option<Vec<String>>,
    signal: &ApprovalSignal,
  ) -> KehtoResult<CountResult> {
    if filters.is_empty() || filters.iter().any(|f| !self.is_filter_supported(f)) {
      return Err(KehtoError::Invalid("empty filters are too broad to count"));
    }
    let ctx = &self.context;
    if ctx.timeout.is_zero() || ctx.timeout > Duration::from_millis(i32::MAX as u64) {
      return Err(KehtoError::Invalid(
        "count timeout must be positive and at most 2147483647 ms",
      ));
    }
    let deadline = tokio::time::Instant::now() + ctx.timeout;
    approved(signal, async {
      let relays = match planned_relays {
        Some(plan) => plan,
        None => self.plan_count(&filters).await?,
      };
      let mut stream = rx::try_bounded(ctx.pool.count(relays, filters), ctx.capacity);
      let mut received = CountSnapshot::new();
      while let Ok(Some(message)) = tokio::time::timeout_at(deadline, stream.next()).await {
        received = message?;
      }
      received
        .into_iter()
        .filter(|(_, out)| out.count <= 9_007_199_254_740_991)
        .max_by_key(|(_, out)| out.count)
        .map(|(relay, out)| CountResult {
          relays: vec![relay],
          count: out.count,
          approximate: out.approximate.unwrap_or_default(),
        })
        .ok_or(KehtoError::Invalid("no relay answered the count"))
    })
    .await
  }
}
