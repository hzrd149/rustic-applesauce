//! Demand-driven sharing for cold, finite streams.

#[cfg(test)]
mod tests {
  use super::{ResetPolicy, ShareConfig, Shared};
  use crate::streams::BoxStream;
  use futures_util::StreamExt;
  use futures_util::stream;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[tokio::test]
  async fn concurrent_first_demand_opens_one_cold_session() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Ok::<_, &'static str>(7)])) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();

    let (left, right) = tokio::join!(first.next(), second.next());

    assert_eq!(left, Some(Ok(7)));
    assert_eq!(right, Some(Ok(7)));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn final_view_immediate_reset_drops_session_tree_once() {
    struct Session(Arc<AtomicUsize>);
    impl Drop for Session {
      fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
      }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&drops);
    let shared = Shared::new(
      move || {
        let session = Session(Arc::clone(&observed));
        Box::pin(async_stream::stream! {
          let _session = session;
          std::future::pending::<()>().await;
          yield Ok::<u8, &'static str>(0);
        }) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();
    futures_util::poll!(&mut first.next());
    futures_util::poll!(&mut second.next());

    drop(first);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(second);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }
}
