//! Route managed requests at the socket read boundary, before any lossy
//! broadcast cursor. Passive observers retain their existing independent view.
use super::{
  BoxStream, ManagedSocket, ManagedSocketEvent, RelayEvent, RelayMessage, ReqMode, SocketFrame,
  StreamError, decode_frame,
};
use crate::streams::Multicast;
use crate::transport::connection::{ConnectionEvent, FrameRouter};
use async_stream::stream;
use futures_util::{StreamExt, future::BoxFuture};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_util::sync::CancellationToken;

/// Opens one inbox for all wire IDs in a logical request. IDs correlate
/// REQ, COUNT and Negentropy exchanges, or the event ID of an OK reply.
/// Registration is synchronous so replies cannot race the request write.
/// Obtaining this callback must be inert. Calling it registers the inbox.
pub type RequestRouter<'s, P> =
  Box<dyn FnOnce(&[String], ReqMode) -> BoxStream<RelayEvent<P>> + Send + 's>;

type Reply = RelayEvent<ManagedSocketEvent>;
type Pending = BoxFuture<'static, ()>;

// Bound head-of-line blocking if an application keeps a finite stream alive
// without polling it. Dropping that stream releases the wait immediately.
const STALL_LIMIT: Duration = Duration::from_secs(5);

enum Inbox {
  Live(Multicast<Reply>),
  Finite(mpsc::Sender<Reply>, CancellationToken),
}

impl Inbox {
  fn open(mode: ReqMode, capacity: usize) -> (Self, BoxStream<Reply>) {
    match mode {
      ReqMode::Subscribe => {
        let bus = Multicast::new(capacity);
        let replies = bus
          .subscribe()
          .map(|message| message.unwrap_or_else(delivery_error));
        (Self::Live(bus), Box::pin(replies))
      }
      ReqMode::Request => {
        let (sender, mut receiver) = mpsc::channel(capacity);
        let stalled = CancellationToken::new();
        let failed = stalled.clone();
        let replies = stream! {
          loop {
            tokio::select! {
              biased;
              Some(message) = receiver.recv() => yield message,
              _ = failed.cancelled() => {
                yield delivery_error(StreamError::Lagged { missed: 1 });
                return;
              }
            }
          }
        };
        (Self::Finite(sender, stalled), Box::pin(replies))
      }
    }
  }

  fn send(&self, reply: Reply) -> Option<Pending> {
    match self {
      Self::Live(bus) => {
        bus.send(reply);
      }
      Self::Finite(sender, stalled) if !stalled.is_cancelled() => {
        if let Err(TrySendError::Full(reply)) = sender.try_send(reply) {
          let sender = sender.clone();
          let stalled = stalled.clone();
          return Some(Box::pin(async move {
            if tokio::time::timeout(STALL_LIMIT, sender.send(reply))
              .await
              .is_err()
            {
              stalled.cancel();
            }
          }));
        }
      }
      _ => {}
    }
    None
  }
}

fn delivery_error(error: StreamError) -> Reply {
  RelayEvent::Parent(ManagedSocketEvent::Delivery(error))
}

#[derive(Default)]
struct Routes {
  listeners: HashMap<String, Vec<Weak<Inbox>>>,
  passive: Option<Multicast<Reply>>,
}

impl Routes {
  fn register(
    &mut self,
    ids: &[String],
    mode: ReqMode,
    capacity: usize,
  ) -> (Arc<Inbox>, BoxStream<Reply>) {
    // Weak destinations never retain demand after cancellation. Compact on
    // registration so even an idle, long-lived session has bounded history.
    self.listeners.retain(|_, listeners| {
      listeners.retain(|listener| listener.strong_count() > 0);
      !listeners.is_empty()
    });
    let (inbox, replies) = Inbox::open(mode, capacity);
    let inbox = Arc::new(inbox);
    for id in ids {
      self
        .listeners
        .entry(id.clone())
        .or_default()
        .push(Arc::downgrade(&inbox));
    }
    (inbox, replies)
  }

  fn destinations(&self, reply: &Reply) -> Option<&[Weak<Inbox>]> {
    let bad;
    let id = match reply {
      RelayEvent::Message(
        RelayMessage::Event { id, .. }
        | RelayMessage::Eose { id }
        | RelayMessage::Closed { id, .. }
        | RelayMessage::Count { id, .. }
        | RelayMessage::Ok { event_id: id, .. }
        | RelayMessage::NegMsg { id, .. }
        | RelayMessage::NegErr { id, .. },
      ) => id.as_str(),
      RelayEvent::DecodeError(error) => {
        // Preserve diagnostics attributable to a request, even when the
        // enclosed event does not deserialize. Other errors stay relay-wide.
        bad = serde_json::from_str::<serde_json::Value>(&error.raw).ok()?;
        bad.get(1)?.as_str()?
      }
      _ => return None,
    };
    self.listeners.get(id).map(Vec::as_slice)
  }
}

impl FrameRouter for Routes {
  fn dispatch(&mut self, event: &ConnectionEvent) -> Option<Pending> {
    if let ConnectionEvent::Frame { frame } = event {
      return self.route(frame);
    }
    if !matches!(event, ConnectionEvent::Opened) {
      self.listeners.clear();
    }
    if let Some(bus) = &self.passive {
      bus.send(RelayEvent::Parent(ManagedSocketEvent::Connection(
        event.clone(),
      )));
    }
    None
  }
}

impl Routes {
  fn route(&mut self, frame: &SocketFrame) -> Option<Pending> {
    let reply = decode_frame(frame);
    if let Some(bus) = &self.passive {
      bus.send(reply.clone());
    }
    // Dropped listeners can remain in the table until the next registration.
    // Send an owned reply to a sole survivor even after a duplicate leaves.
    let mut listeners = self
      .destinations(&reply)?
      .iter()
      .filter_map(Weak::upgrade)
      .peekable();
    let first = listeners.next()?;
    if listeners.peek().is_none() {
      return first.send(reply);
    }
    // Explicit, repeated wire IDs may have more than one local listener.
    // Wait concurrently so slow duplicates share the same stall deadline.
    let waits = listeners
      .filter_map(|inbox| inbox.send(reply.clone()))
      .collect::<Vec<_>>();
    let primary = first.send(reply);
    Some(Box::pin(async move {
      futures_util::future::join_all(waits.into_iter().chain(primary)).await;
    }))
  }
}

pub(super) fn observe(socket: &ManagedSocket) -> BoxStream<Reply> {
  socket.observe_routed::<Routes, _>(|routes, capacity| {
    let bus = routes
      .passive
      .get_or_insert_with(|| Multicast::new(capacity));
    Box::pin(
      bus
        .subscribe()
        .map(|message| message.unwrap_or_else(delivery_error)),
    ) as BoxStream<_>
  })
}

pub(super) fn open(socket: &ManagedSocket, ids: &[String], mode: ReqMode) -> BoxStream<Reply> {
  let (lease, (inbox, mut replies)) =
    socket.routed::<Routes, _>(|routes, capacity| routes.register(ids, mode, capacity));
  Box::pin(stream! {
    let _inbox = inbox;
    let ended = lease.ended();
    tokio::pin!(ended);
    loop {
      tokio::select! {
        biased;
        reply = replies.next() => match reply {
          Some(reply) => yield reply,
          None => return,
        },
        terminal = &mut ended => {
          if let Some(event) = terminal {
            yield RelayEvent::Parent(ManagedSocketEvent::Connection(event));
          }
          return;
        }
      }
    }
  })
}

#[cfg(test)]
mod tests;
