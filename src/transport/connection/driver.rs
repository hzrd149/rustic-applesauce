use super::*;

/// A session is owned by the explicit driver. Leases only register demand and
/// wait on the gate they captured, so an old waiter cannot follow a retry.
pub(super) struct DriverRunner {
  pub(super) shared: Arc<ManagerState>,
  pub(super) config: ConnectionConfig,
  pub(super) connector: Arc<dyn TransportConnector>,
  pub(super) backoff: ConstructionBackoff,
}

impl DriverRunner {
  pub(super) async fn run(self) -> Result<(), ConnectionDriverError> {
    while !self.shared.should_stop() {
      if !self.shared.has_demand() {
        self.shared.changed.notified().await;
        continue;
      }

      let connection = async {
        self.backoff.wait().await;
        self.shared.state.set(ConnectionState::Connecting {
          attempt: self.backoff.failed_attempts().saturating_add(1),
        });
        let config = self.config.websocket.clone();
        let connection = self
          .connector
          .connect_with_config(self.shared.url.clone(), config);
        timeout(self.config.connect_timeout, connection)
          .await
          .unwrap_or(Err(ConnectionError::ConnectTimeout))
      };
      tokio::select! {
        biased;
        _ = self.interrupted() => {
          self.shared.state.set(ConnectionState::Dormant);
        }
        connected = connection => match connected {
          Ok(transport) => self.run_open(transport).await,
          Err(error) => {
            let mut session = self.shared.session.lock().unwrap();
            self.failed(&mut session, error, ConnectionFailure::Setup);
          }
        }
      }
    }
    Ok(())
  }

  /// There is exactly one consumer of the notification permit in each phase.
  /// A drop between the check and await stores a permit for this driver.
  async fn interrupted(&self) {
    while !self.shared.should_stop() && self.shared.has_demand() {
      self.shared.changed.notified().await;
    }
  }

  fn failed(&self, session: &mut Session, error: ConnectionError, failure: ConnectionFailure) {
    self.backoff.record_failure(failure);
    let cause = Arc::new(error);
    let attempt = self.backoff.failed_attempts();
    let retry_at = Instant::now() + self.backoff.remaining_cooldown();
    self.shared.backoff.set(BackoffState::CoolingDown {
      failed_attempts: attempt,
      retry_at,
      cause: cause.clone(),
    });
    self.shared.state.set(ConnectionState::BackingOff {
      attempt,
      retry_at,
      error: cause.clone(),
    });
    self.shared.disconnect(session, cause);
  }

  async fn run_open(&self, transport: BoxTransport) {
    let (commands, mut receiver) = mpsc::channel(self.config.command_capacity);
    let gate = {
      let mut session = self.shared.session.lock().unwrap();
      self.backoff.record_open();
      self.shared.backoff.set(BackoffState::Ready);
      self.shared.set_demand_state(&session);
      session.gate.set(Some(Ok(commands)));
      self.shared.emit(&mut session, ConnectionEvent::Opened);
      session.gate.clone()
    };
    let (mut writer, mut reader) = transport.split();
    let stable = tokio::time::sleep(self.config.stable_interval);
    tokio::pin!(stable);
    let mut stabilized = false;

    {
      // Keep the write future pinned across read and lifecycle wakeups. A
      // blocked flush cannot stop reads, idle expiry or explicit shutdown.
      let writes = async {
        // A liveness reset invalidates queued writes before the next flush.
        tokio::select! {
          biased;
          _ = gate.wait_for(|status| matches!(status, Some(Err(_)))) => None,
          error = write_commands(&mut writer, &mut receiver) => Some(Err(error)),
        }
      };
      tokio::pin!(writes);
      let mut delivery: Option<BoxFuture<'static, ()>> = None;
      loop {
        if self.shared.should_stop() {
          self.shared.begin_shutdown();
          break;
        }
        let idle = match self.shared.state.get() {
          ConnectionState::KeepingAlive { until } => Some(until),
          _ => None,
        };
        // Check the deadline even if incoming data won the race with it.
        if idle.is_some() && self.shared.retire_if_idle() {
          break;
        }
        let incoming = tokio::select! {
          incoming = async {
            // A lifecycle wakeup may cancel this branch. Retain the pending
            // delivery and its original deadline across such wakeups.
            if let Some(wait) = &mut delivery {
              wait.await;
              delivery = None;
            }
            reader.next().await
          } => incoming,
          outcome = &mut writes => outcome,
          _ = self.shared.changed.notified() => continue,
          _ = wait_for_session_idle(idle) => continue,
          _ = &mut stable, if !stabilized => {
            self.backoff.refresh_stability();
            stabilized = true;
            continue;
          }
        };
        let mut session = self.shared.session.lock().unwrap();
        // An explicit reconnect can race any of the I/O wakeups above.
        if !Arc::ptr_eq(&session.gate, &gate) {
          break;
        }
        match incoming {
          Some(Ok(frame)) => {
            delivery = self.shared.emit(
              &mut session,
              ConnectionEvent::Frame {
                frame: Arc::new(frame),
              },
            );
          }
          Some(Err(error)) => {
            self.failed(&mut session, error, ConnectionFailure::Transport);
            break;
          }
          None => {
            self.shared.finish_clean(&mut session);
            break;
          }
        }
      }
    }
    // The gate already contains the terminal cause before pending commands
    // lose their acknowledgement senders, including the write in flight.
    drop(receiver);
    let _ = bounded_close(self.config.websocket.close_timeout, writer.close()).await;
  }
}

impl Drop for DriverRunner {
  fn drop(&mut self) {
    // Includes abortion by the application and dropping an unpolled driver.
    self.shared.shutdown.store(true, Ordering::Release);
    self.shared.begin_shutdown();
    let mut session = self.shared.session.lock().unwrap();
    self.shared.emit(&mut session, ConnectionEvent::Cancelled);
    self.shared.backoff.set(BackoffState::Ready);
    self.shared.state.set(ConnectionState::Stopped);
  }
}

pub(super) async fn write_commands(
  writer: &mut futures_util::stream::SplitSink<BoxTransport, SocketFrame>,
  commands: &mut mpsc::Receiver<Command>,
) -> ConnectionError {
  while let Some(Command { frame, result }) = commands.recv().await {
    let outcome = writer.send(frame).await;
    let _ = result.send(outcome.clone().map_err(LeaseSendError::Write));
    if let Err(error) = outcome {
      return error;
    }
  }
  // An open gate retains the sender for the lifetime of the transport.
  ConnectionError::Write("connection command channel closed".into())
}

async fn wait_for_session_idle(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}
