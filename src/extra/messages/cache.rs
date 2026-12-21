use super::MessageError;
use crate::extra::helpers::idle_timeout;
use crate::loaders::{CacheEmission, CacheRequest};
use crate::rx::{self, ObservableExt, Rx};
use crate::{Event, Filter};
use std::time::Duration;

pub(crate) fn cache_events(
  cache: &CacheRequest,
  filters: Vec<Filter>,
  timeout: Duration,
) -> Rx<Event, MessageError> {
  let cache = cache.clone();
  idle_timeout(rx::defer(move || cache(filters.clone())), timeout)
    .filter_map(|emission| match emission {
      CacheEmission::Event(event) => Some(event),
      CacheEmission::Release => None,
    })
    .map_err(MessageError::from)
    .into_cloneable_boxed()
}
