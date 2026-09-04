use futures_util::StreamExt;
use rustic_applesauce::Event;
use rustic_applesauce::relay::{PublishEvent, RequestEvent};
use rustic_applesauce::streams::BoxStream;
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

pub async fn print_publish<P: Debug>(mut events: BoxStream<PublishEvent<P>>) {
  while let Some(item) = events.next().await {
    match item {
      PublishEvent::Parent(parent) => println!("[parent] {parent:?}"),
      PublishEvent::Sent { event_id } => println!("[publish] sent {}", short_id(&event_id)),
      PublishEvent::Ok { accepted, message } => {
        println!("[publish] OK accepted={accepted} message={message:?}")
      }
      PublishEvent::Notice(message) => println!("[relay] NOTICE: {message}"),
      PublishEvent::DecodeError(error) => println!("[codec] {error}"),
      PublishEvent::CapabilityMissing(capability) => {
        println!("[capability] {capability:?} is unavailable on this backend")
      }
      PublishEvent::Error(error) => println!("[publish] error: {error}"),
      PublishEvent::Completed => {
        println!("[publish] completed");
        break;
      }
    }
  }
}

fn short_id(id: &str) -> &str {
  id.get(..12).unwrap_or(id)
}
