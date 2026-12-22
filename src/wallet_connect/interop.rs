use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;

use super::WalletConnectError;
use crate::{Filter, signers::SignerError, streams::ShareError};

mod pool;

pub use crate::signers::{
  NostrConnectionMethodsOptions, NostrPool, NostrPublishMethod, NostrSubscription,
  NostrSubscriptionMethod, get_connection_methods,
};

impl<E: Into<WalletConnectError>> From<ShareError<E>> for WalletConnectError {
  fn from(error: ShareError<E>) -> Self {
    match error {
      ShareError::Source(e) => e.into(),
      ShareError::Lagged { missed } => Self::Lagged(missed),
    }
  }
}

// Retry only the read side. Replaying a failed publish could repeat a payment.
pub(super) fn live_events(
  pool: Arc<dyn NostrPool>,
  relays: Vec<String>,
  filters: Vec<Filter>,
) -> Result<NostrSubscription, SignerError> {
  let initial = pool.subscription(&relays, &filters)?;
  Ok(Box::pin(async_stream::stream! {
    let mut subscription = Ok(initial);
    loop {
      if let Ok(mut events) = subscription {
        while let Some(item) = events.next().await {
          match item {
            Ok(event) if filters.iter().any(|filter| filter.matches(&event)) => yield Ok(event),
            Ok(_) => {}
            Err(error @ SignerError::Lagged { .. }) => yield Err(error),
            Err(_) => break,
          }
        }
      }
      tokio::time::sleep(Duration::from_millis(100)).await;
      subscription = pool.subscription(&relays, &filters);
    }
  }))
}
