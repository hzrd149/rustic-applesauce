use super::MessageError;
use crate::rx::rx_rust::operators::creating::timer::Timer;
use crate::rx::{self, DeliveryError, ObservableExt, Rx, TokioScheduler};
use crate::streams::{BoxStream, Capacity};
use crate::{Event, Filter};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;

pub(crate) fn observe<T: Send + Sync + Clone + 'static>(sender: &watch::Sender<T>) -> Rx<T> {
  let receiver = sender.subscribe();
  rx::defer(move || {
    let mut updates = receiver.clone();
    let current = updates.borrow_and_update().clone();
    rx::of(current)
      .concat(rx::cold(move || WatchStream::from_changes(updates.clone())))
      .into_cloneable_boxed()
  })
}

impl From<DeliveryError<MessageError>> for MessageError {
  fn from(error: DeliveryError<MessageError>) -> Self {
    match error {
      DeliveryError::Lagged { missed } => Self::Lagged(missed),
      DeliveryError::Source(cause) => cause,
    }
  }
}

pub(crate) fn incoming<T: Send + 'static>(
  source: Rx<T, MessageError>,
) -> BoxStream<Result<T, MessageError>> {
  rx::try_bounded(source, Capacity::new(512).expect("positive inbox capacity"))
    .map(|item| item.map_err(MessageError::from))
    .boxed()
}

pub fn with_fallback<T: Clone + Send + Sync + 'static, E: Send + 'static>(
  source: Rx<Option<T>, E>,
  fallback: T,
  delay: Duration,
) -> Rx<T> {
  let initial = rx::of(None)
    .with_error_type()
    .concat(source)
    .into_cloneable_boxed();
  let delayed = fallback.clone();
  rx::switch_map(initial, move |value| match value {
    Some(value) => rx::of(value).with_error_type().into_cloneable_boxed(),
    None => Timer::new(delayed.clone(), delay, TokioScheduler::current())
      .with_error_type()
      .into_cloneable_boxed(),
  })
  .default_if_empty(fallback.clone())
  .catch(move |_| rx::of(fallback.clone()))
  .into_cloneable_boxed()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimelinePageOptions {
  pub since: Option<u64>,
  pub until: Option<u64>,
  pub page_size: usize,
}

pub trait TimelineItem {
  fn created_at(&self) -> u64;
}

impl TimelineItem for Event {
  fn created_at(&self) -> u64 {
    self.created_at
  }
}

pub fn page_timeline<T, F, Fut>(
  filters: Vec<Filter>,
  mut read: F,
  options: TimelinePageOptions,
) -> BoxStream<Result<T, MessageError>>
where
  T: TimelineItem + Send + 'static,
  F: FnMut(Vec<Filter>) -> Fut + Send + 'static,
  Fut: Future<Output = Result<Vec<T>, MessageError>> + Send + 'static,
{
  let TimelinePageOptions {
    since,
    mut until,
    page_size,
  } = options;
  assert!(page_size > 0, "page size must be positive");
  let window = move |start: Option<u64>, end: Option<u64>, limit: Option<usize>| {
    filters
      .iter()
      .map(|filter| Filter {
        since: start.or(filter.since),
        until: end.or(filter.until),
        limit: limit.or(filter.limit),
        ..filter.clone()
      })
      .collect()
  };
  Box::pin(async_stream::try_stream! {
    while until.zip(since).is_none_or(|(end, start)| end >= start) {
      // The core matcher treats until=0 as an absent upper bound.
      // Read the epoch second in full and enforce it here.
      let mut page = read(window(since, until, (until != Some(0)).then_some(page_size))).await?;
      if until == Some(0) {
        page.retain(|item| item.created_at() == 0);
      }
      let Some(oldest) = page.iter().map(TimelineItem::created_at).min() else {
        break;
      };
      until.is_none_or(|prior| oldest <= prior)
        .then_some(()).ok_or(MessageError::InvalidData)?;
      // The final second of a limited page may include more ties than
      // the entire page. Re-read it without the pagination limit.
      let boundary = read(window(Some(oldest), Some(oldest), None)).await?;
      for item in page {
        if item.created_at() > oldest {
          yield item;
        }
      }
      for item in boundary {
        if item.created_at() == oldest {
          yield item;
        }
      }
      let Some(next) = oldest.checked_sub(1) else {
        break;
      };
      until = Some(next);
    }
  })
}
