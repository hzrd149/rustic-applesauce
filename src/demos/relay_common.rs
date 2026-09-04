use futures_util::StreamExt;
use rustic_applesauce::Event;
use rustic_applesauce::relay::{PublishAck, RequestEvent};
use std::fmt::Debug;

pub async fn print_request<S, E>(events: S) -> Option<Event>
where
  S: futures_util::Stream<Item = Result<RequestEvent, E>>,
  E: Debug,
{
  let mut events = Box::pin(events);
  let mut first = None;
  while let Some(item) = events.next().await {
    match item {
      Ok(RequestEvent::Event(event)) => {
        println!(
          "[req] event kind={} id={} content={:?}",
          event.kind,
          short_id(&event.id),
          event.snippet(72)
        );
        first.get_or_insert(event);
      }
      Ok(RequestEvent::Eose) => {
        println!("[req] completed");
        break;
      }
      Ok(RequestEvent::Closed { message }) => println!("[req] CLOSED: {message}"),
      Err(error) => println!("[req] error: {error:?}"),
    }
  }
  first
}

pub async fn print_publish<S, E>(events: S)
where
  S: futures_util::Stream<Item = Result<PublishAck, E>>,
  E: Debug,
{
  let mut events = Box::pin(events);
  while let Some(item) = events.next().await {
    match item {
      Ok(PublishAck { accepted, message }) => {
        println!("[publish] OK accepted={accepted} message={message:?}")
      }
      Err(error) => println!("[publish] error: {error:?}"),
    }
  }
}

fn short_id(id: &str) -> &str {
  id.get(..12).unwrap_or(id)
}
