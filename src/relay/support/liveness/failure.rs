use super::LivenessFailure;
use crate::relay::protocol::{
  ParentSignal, RelayClientError, RelayConnectionClosedError, RelayConnectionError,
};
use crate::relay::{PooledRelayError, RelayGroupError, RelayIdentity};
use crate::transport::ManagedSocketEvent;

pub trait RequestFailure {
  fn classify(self, relay: &str) -> LivenessFailure;
}

impl RequestFailure for LivenessFailure {
  fn classify(self, _: &str) -> LivenessFailure {
    self
  }
}

impl<P: ParentSignal> RequestFailure for &RelayClientError<P> {
  fn classify(self, _: &str) -> LivenessFailure {
    match self {
      RelayClientError::FirstResponseTimeout(_) => LivenessFailure::FirstResponseTimeout,
      _ if self.is_reconnectable() => LivenessFailure::Connection,
      _ => LivenessFailure::Other,
    }
  }
}

impl RequestFailure for &RelayConnectionClosedError {
  fn classify(self, _: &str) -> LivenessFailure {
    LivenessFailure::Close {
      was_clean: self.was_clean,
    }
  }
}

impl RequestFailure for &RelayConnectionError {
  fn classify(self, _: &str) -> LivenessFailure {
    LivenessFailure::Connection
  }
}

impl RequestFailure for &RelayGroupError {
  fn classify(self, relay: &str) -> LivenessFailure {
    let Ok(identity) = RelayIdentity::try_new(relay) else {
      return LivenessFailure::Other;
    };
    let mut group = self;
    // Only the requested member can provide evidence of its health. Owned
    // group outcomes cannot point back to a parent through a borrowed link.
    loop {
      let Some(failure) = group.outcomes().and_then(|entries| entries.get(&identity)) else {
        return LivenessFailure::Other;
      };
      if let Some(classification) = failure.liveness() {
        return classification;
      }
      let cause = &*failure.0;
      if let Some(inner) = cause.downcast_ref::<RelayGroupError>() {
        group = inner;
        continue;
      }
      type Client = RelayClientError<ManagedSocketEvent>;
      if let Some(PooledRelayError::Relay(error)) = cause.downcast_ref::<PooledRelayError<Client>>()
      {
        return error.classify(relay);
      }
      if let Some(error) = cause.downcast_ref::<Client>() {
        return error.classify(relay);
      }
      if let Some(error) = cause.downcast_ref::<RelayConnectionError>() {
        return error.classify(relay);
      }
      if let Some(error) = cause.downcast_ref::<RelayConnectionClosedError>() {
        return error.classify(relay);
      }
      return LivenessFailure::Other;
    }
  }
}
