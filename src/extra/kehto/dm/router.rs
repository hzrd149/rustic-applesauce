use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DmRoutingMessage {
  pub protocol: String,
  pub id: String,
  pub sender_pubkey: String,
  pub created_at: u64,
}

#[derive(Clone, Default)]
pub struct DmRoutingContext {
  pub request: DmSendRequest,
  pub owner_pubkey: String,
  pub protocols: BTreeMap<String, DmProtocolAvailability>,
  pub last_message: Option<DmRoutingMessage>,
  pub last_incoming_message: Option<DmRoutingMessage>,
  pub signal: ApprovalSignal,
}

pub type DmRouteRule =
  Arc<dyn Fn(DmRoutingContext) -> BoxFuture<'static, KehtoResult<Option<String>>> + Send + Sync>;
pub type DmSendRouter =
  Arc<dyn Fn(DmRoutingContext) -> BoxFuture<'static, KehtoResult<String>> + Send + Sync>;

pub fn first_matching_route(rules: Vec<DmRouteRule>) -> DmSendRouter {
  let rules = Arc::new(rules);
  Arc::new(move |context| {
    let rules = rules.clone();
    Box::pin(async move {
      for rule in rules.iter() {
        let next = approved(&context.signal, async { rule(context.clone()).await }).await?;
        if context.signal.is_cancelled() {
          return Err(KehtoError::Revoked);
        }
        if let Some(selected) = next {
          return Ok(selected);
        }
      }
      Err(KehtoError::Invalid("No eligible DM protocol found"))
    })
  })
}

pub fn use_protocol(protocol: impl Into<String>) -> DmSendRouter {
  let protocol = protocol.into();
  Arc::new(move |_| Box::pin(std::future::ready(Ok(protocol.clone()))))
}

fn eligible(protocol: String, predicate: fn(&DmProtocolAvailability) -> bool) -> DmRouteRule {
  Arc::new(move |context| {
    let candidate = context.protocols.get(&protocol);
    let supported = candidate.is_some_and(|candidate| candidate.can_send && predicate(candidate));
    Box::pin(std::future::ready(Ok(supported.then(|| protocol.clone()))))
  })
}

pub fn use_protocol_when_supported(protocol: impl Into<String>) -> DmRouteRule {
  eligible(protocol.into(), |candidate| {
    candidate.support == DmProtocolSupport::Supported
  })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DmDirection {
  #[default]
  Any,
  Incoming,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LastMessageProtocolOptions {
  pub direction: DmDirection,
}

pub fn use_last_message_protocol(options: LastMessageProtocolOptions) -> DmRouteRule {
  Arc::new(move |context| {
    let last = match options.direction {
      DmDirection::Any => context.last_message,
      DmDirection::Incoming => context.last_incoming_message,
    };
    let eligible = last.filter(|message| {
      context
        .protocols
        .get(&message.protocol)
        .is_some_and(|candidate| candidate.can_send)
    });
    Box::pin(std::future::ready(Ok(eligible.map(|m| m.protocol))))
  })
}

pub fn use_wrapped_when_advertised() -> DmRouteRule {
  use_protocol_when_supported("nip17")
}

pub fn use_legacy_when_inbox_advertised() -> DmRouteRule {
  use_protocol_when_supported("nip04")
}

pub fn use_wrapped_fallback() -> DmRouteRule {
  eligible("nip17".into(), |candidate| candidate.has_fallback)
}

pub fn default_dm_router() -> DmSendRouter {
  first_matching_route(vec![
    use_last_message_protocol(Default::default()),
    use_wrapped_when_advertised(),
    use_legacy_when_inbox_advertised(),
  ])
}
