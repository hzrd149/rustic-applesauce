use super::*;
use std::any::Any;

/// One protocol dispatcher per managed socket. It drops active routes on
/// disconnect. Only a full inbox may suspend the reader, never the writer.
pub(crate) trait FrameRouter: Any + Send {
  fn dispatch(&mut self, event: &ConnectionEvent) -> Option<BoxFuture<'static, ()>>;
}

impl Session {
  fn router<R: FrameRouter + Default>(&mut self) -> &mut R {
    let router = self.router.get_or_insert_with(|| Box::new(R::default()));
    (router.as_mut() as &mut dyn Any)
      .downcast_mut::<R>()
      .expect("one wire protocol per managed connection")
  }
}

impl ManagedSocket {
  /// Register before writing the opening frame, under the same lock used
  /// to retire a session. A retry gets fresh queues.
  pub(crate) fn routed<R: FrameRouter + Default, T>(
    &self,
    register: impl FnOnce(&mut R, usize) -> T,
  ) -> (ConnectionLease, T) {
    let mut session = self.shared.session.lock().unwrap();
    let inbox = register(session.router(), self.shared.event_capacity);
    (self.shared.acquire(&mut session), inbox)
  }

  /// Attach a passive view without opening a connection or holding a lease.
  pub(crate) fn observe_routed<R: FrameRouter + Default, T>(
    &self,
    register: impl FnOnce(&mut R, usize) -> T,
  ) -> T {
    let mut session = self.shared.session.lock().unwrap();
    register(session.router(), self.shared.event_capacity)
  }
}

impl ConnectionLease {
  /// Lifecycle signals cannot compete with data for the final inbox slot.
  /// Clean EOF completes the stream after all admitted frames are drained.
  pub(crate) async fn ended(&self) -> Option<ConnectionEvent> {
    match self
      .gate
      .wait_for(|gate| matches!(gate, Some(Err(_))))
      .await
    {
      Some(Err(LeaseSendError::Write(cause))) => Some(ConnectionEvent::Disconnected {
        cause: Arc::new(cause),
        will_retry: false,
      }),
      Some(Err(LeaseSendError::DriverStopped)) => Some(ConnectionEvent::Cancelled),
      _ => None,
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::FutureExt;

  #[tokio::test]
  async fn terminal_causes_belong_to_only_the_registered_session() {
    let (socket, _driver) = managed_socket("ws://127.0.0.1/", ConnectionConfig::default()).unwrap();
    let failed = socket.lease();
    assert!(failed.ended().now_or_never().is_none());
    let cause = Arc::new(ConnectionError::Read("closed".into()));
    socket
      .shared
      .disconnect(&mut socket.shared.session.lock().unwrap(), cause.clone());
    let clean = socket.lease();
    socket
      .shared
      .finish_clean(&mut socket.shared.session.lock().unwrap());
    assert_eq!(clean.ended().await, None);
    assert_eq!(
      failed.ended().await,
      Some(ConnectionEvent::Disconnected {
        cause,
        will_retry: false,
      })
    );
  }
}
