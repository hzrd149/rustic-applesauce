//! Capability-aware NIP-01 backend implemented with `nak` child processes.

use crate::event::{Event, Filter};
use crate::layered::{BoxEventStream, ParentSignal, Socket, SocketSendError};
use crate::nip01::{RelayCapabilities, RelayEvent, RelayMessage, ReqMode, TypedRelaySocket};
use futures_util::future::BoxFuture;
use futures_util::{Future, StreamExt};
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::{BroadcastStream, LinesStream};

#[derive(Clone, Debug)]
/// Executable and buffering settings for the `nak` process backend.
pub struct NakConfig {
  /// Path or command name used to spawn `nak`.
  pub program: PathBuf,
  /// Number of process and relay values retained per subscriber.
  pub event_capacity: usize,
}

impl Default for NakConfig {
  fn default() -> Self {
    Self {
      program: PathBuf::from("nak"),
      event_capacity: 256,
    }
  }
}

#[derive(Clone, Debug)]
/// Observable child-process lifecycle and output retained by relay streams.
pub enum NakProcessEvent {
  Idle,
  Spawned {
    operation: String,
    pid: Option<u32>,
    command: &'static str,
  },
  Stdout {
    operation: String,
    line: String,
  },
  Stderr {
    operation: String,
    line: String,
  },
  Exited {
    operation: String,
    success: bool,
    code: Option<i32>,
  },
  Cancelled {
    operation: String,
  },
  SpawnError {
    operation: String,
    error: String,
  },
  IoError {
    operation: String,
    error: String,
  },
  Lagged {
    missed: u64,
  },
  Stopped,
}

impl ParentSignal for NakProcessEvent {
  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Exited { operation: id, .. }
      | Self::Cancelled { operation: id }
      | Self::SpawnError { operation: id, .. } => id == operation,
      _ => false,
    }
  }
}

#[derive(Clone, Debug)]
/// Commands consumed by the `nak` backend driver.
pub enum NakCommand {
  Req {
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  },
  Close {
    id: String,
  },
  Event(Event),
}

#[derive(Clone)]
/// Cloneable typed relay socket implemented with `nak req` and `nak event`.
pub struct NakSocket {
  commands: mpsc::Sender<NakCommand>,
  events: broadcast::Sender<RelayEvent<NakProcessEvent>>,
  stopped: Arc<AtomicBool>,
}

/// Explicit future that owns all child processes for a [`NakSocket`].
pub struct NakDriver {
  future: Pin<Box<dyn Future<Output = Result<(), NakDriverError>> + Send>>,
}

impl Future for NakDriver {
  type Output = Result<(), NakDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal failure returned by the `nak` driver itself.
pub struct NakDriverError(pub String);

impl fmt::Display for NakDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for NakDriverError {}

/// Builds a process-backed typed relay socket and its explicit driver.
pub fn nak_socket(relay: impl Into<Arc<str>>, config: NakConfig) -> (NakSocket, NakDriver) {
  assert!(config.event_capacity > 0, "event capacity must be non-zero");
  let (commands_tx, commands_rx) = mpsc::channel(64);
  let (events_tx, _) = broadcast::channel(config.event_capacity);
  let stopped = Arc::new(AtomicBool::new(false));
  let socket = NakSocket {
    commands: commands_tx,
    events: events_tx.clone(),
    stopped: stopped.clone(),
  };
  let runner = NakRunner {
    relay: relay.into(),
    program: config.program,
    commands: commands_rx,
    events: events_tx,
    stopped,
  };
  let driver = NakDriver {
    future: Box::pin(runner.run()),
  };
  (socket, driver)
}

impl Socket for NakSocket {
  type Outbound = NakCommand;
  type Event = RelayEvent<NakProcessEvent>;

  fn events(&self) -> BoxEventStream<Self::Event> {
    let initial = futures_util::stream::once(async { RelayEvent::Parent(NakProcessEvent::Idle) });
    let live = BroadcastStream::new(self.events.subscribe()).map(|event| match event {
      Ok(event) => event,
      Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(missed)) => {
        RelayEvent::Parent(NakProcessEvent::Lagged { missed })
      }
    });
    Box::pin(initial.chain(live))
  }

  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SocketSendError>> {
    let commands = self.commands.clone();
    Box::pin(async move {
      commands
        .send(value)
        .await
        .map_err(|_| SocketSendError::Stopped)
    })
  }

  fn try_send(&self, value: Self::Outbound) -> Result<(), SocketSendError> {
    self.commands.try_send(value).map_err(|error| match error {
      mpsc::error::TrySendError::Full(_) => {
        SocketSendError::Failed("nak command queue is full".into())
      }
      mpsc::error::TrySendError::Closed(_) => SocketSendError::Stopped,
    })
  }

  fn shutdown(&self) {
    self.stopped.store(true, Ordering::Release);
    let _ = self.commands.try_send(NakCommand::Close { id: "*".into() });
  }
}

impl TypedRelaySocket for NakSocket {
  type ParentEvent = NakProcessEvent;

  fn relay_events(&self) -> BoxEventStream<RelayEvent<Self::ParentEvent>> {
    self.events()
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SocketSendError>> {
    self.send(NakCommand::Req { id, filters, mode })
  }

  fn close_req(&self, id: String) -> Result<(), SocketSendError> {
    self.try_send(NakCommand::Close { id })
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SocketSendError>> {
    self.send(NakCommand::Event(event))
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities {
      connection_epochs: false,
      eose: false,
      closed_reason: false,
      publish_ack: false,
      multiple_filters: false,
    }
  }

  fn shutdown(&self) {
    Socket::shutdown(self);
  }
}

struct NakRunner {
  relay: Arc<str>,
  program: PathBuf,
  commands: mpsc::Receiver<NakCommand>,
  events: broadcast::Sender<RelayEvent<NakProcessEvent>>,
  stopped: Arc<AtomicBool>,
}

impl NakRunner {
  async fn run(mut self) -> Result<(), NakDriverError> {
    let mut cancellations: HashMap<String, oneshot::Sender<()>> = HashMap::new();
    let mut tasks = tokio::task::JoinSet::new();
    loop {
      tokio::select! {
        command = self.commands.recv() => {
          let Some(command) = command else { break; };
          match command {
            NakCommand::Close { id } if id == "*" => break,
            NakCommand::Close { id } => {
              if let Some(cancel) = cancellations.remove(&id) {
                let _ = cancel.send(());
              }
            }
            NakCommand::Req { id, filters, mode } => {
              if let Some(previous) = cancellations.remove(&id) {
                let _ = previous.send(());
              }
              let (cancel_tx, cancel_rx) = oneshot::channel();
              cancellations.insert(id.clone(), cancel_tx);
              let context = ProcessContext {
                relay: self.relay.clone(),
                program: self.program.clone(),
                events: self.events.clone(),
              };
              tasks.spawn(run_req_process(context, id, filters, mode, cancel_rx));
            }
            NakCommand::Event(event) => {
              let id = event.id.clone();
              let (cancel_tx, cancel_rx) = oneshot::channel();
              cancellations.insert(id.clone(), cancel_tx);
              let context = ProcessContext {
                relay: self.relay.clone(),
                program: self.program.clone(),
                events: self.events.clone(),
              };
              tasks.spawn(run_event_process(context, event, cancel_rx));
            }
          }
        }
        completed = tasks.join_next(), if !tasks.is_empty() => {
          if let Some(Err(error)) = completed {
            return Err(NakDriverError(error.to_string()));
          }
        }
      }
      if self.stopped.load(Ordering::Acquire) {
        break;
      }
    }

    for (_, cancel) in cancellations {
      let _ = cancel.send(());
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    let _ = self
      .events
      .send(RelayEvent::Parent(NakProcessEvent::Stopped));
    Ok(())
  }
}

#[derive(Clone)]
struct ProcessContext {
  relay: Arc<str>,
  program: PathBuf,
  events: broadcast::Sender<RelayEvent<NakProcessEvent>>,
}

async fn run_req_process(
  context: ProcessContext,
  id: String,
  filters: Vec<Filter>,
  mode: ReqMode,
  cancel: oneshot::Receiver<()>,
) {
  let Some(filter) = filters.first() else {
    emit_parent(
      &context.events,
      NakProcessEvent::IoError {
        operation: id,
        error: "REQ requires one filter".into(),
      },
    );
    return;
  };
  let input = match serde_json::to_string(filter) {
    Ok(input) => input,
    Err(error) => {
      emit_parent(
        &context.events,
        NakProcessEvent::IoError {
          operation: id,
          error: error.to_string(),
        },
      );
      return;
    }
  };
  let mut args = vec!["req", "-q"];
  if mode == ReqMode::Subscribe {
    args.push("--stream");
  }
  run_process(context, id, "req", args, input, cancel, true).await;
}

async fn run_event_process(context: ProcessContext, event: Event, cancel: oneshot::Receiver<()>) {
  let id = event.id.clone();
  let input = match serde_json::to_string(&event) {
    Ok(input) => input,
    Err(error) => {
      emit_parent(
        &context.events,
        NakProcessEvent::IoError {
          operation: id,
          error: error.to_string(),
        },
      );
      return;
    }
  };
  run_process(
    context,
    id,
    "event",
    vec!["event", "-q"],
    input,
    cancel,
    false,
  )
  .await;
}

async fn run_process(
  context: ProcessContext,
  operation: String,
  command_name: &'static str,
  args: Vec<&'static str>,
  input: String,
  mut cancel: oneshot::Receiver<()>,
  decode_events: bool,
) {
  let mut command = Command::new(&context.program);
  command
    .args(args)
    .arg(context.relay.as_ref())
    .kill_on_drop(true)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
  let mut child = match command.spawn() {
    Ok(child) => child,
    Err(error) => {
      emit_parent(
        &context.events,
        NakProcessEvent::SpawnError {
          operation,
          error: error.to_string(),
        },
      );
      return;
    }
  };

  emit_parent(
    &context.events,
    NakProcessEvent::Spawned {
      operation: operation.clone(),
      pid: child.id(),
      command: command_name,
    },
  );
  if let Some(mut stdin) = child.stdin.take()
    && let Err(error) = stdin.write_all(format!("{input}\n").as_bytes()).await
  {
    emit_parent(
      &context.events,
      NakProcessEvent::IoError {
        operation: operation.clone(),
        error: error.to_string(),
      },
    );
  }
  let stdout = child.stdout.take().expect("stdout was piped");
  let stderr = child.stderr.take().expect("stderr was piped");
  let mut stdout = LinesStream::new(BufReader::new(stdout).lines());
  let mut stderr = LinesStream::new(BufReader::new(stderr).lines());
  let mut wait = Box::pin(child.wait());
  let mut stdout_open = true;
  let mut stderr_open = true;

  loop {
    tokio::select! {
      biased;
      _ = &mut cancel => {
        emit_parent(&context.events, NakProcessEvent::Cancelled { operation });
        return;
      }
      line = stdout.next(), if stdout_open => match line {
        Some(Ok(line)) if decode_events => match serde_json::from_str::<Event>(&line) {
          Ok(event) => {
            let _ = context.events.send(RelayEvent::Message(RelayMessage::Event {
              id: operation.clone(),
              event,
            }));
          }
          Err(error) => emit_parent(&context.events, NakProcessEvent::IoError {
            operation: operation.clone(),
            error: format!("invalid nak event output: {error}"),
          }),
        },
        Some(Ok(line)) => emit_parent(&context.events, NakProcessEvent::Stdout {
          operation: operation.clone(),
          line,
        }),
        Some(Err(error)) => emit_parent(&context.events, NakProcessEvent::IoError {
          operation: operation.clone(),
          error: error.to_string(),
        }),
        None => stdout_open = false
      },
      line = stderr.next(), if stderr_open => match line {
        Some(Ok(line)) => emit_parent(&context.events, NakProcessEvent::Stderr {
          operation: operation.clone(),
          line,
        }),
        Some(Err(error)) => emit_parent(&context.events, NakProcessEvent::IoError {
          operation: operation.clone(),
          error: error.to_string(),
        }),
        None => stderr_open = false
      },
      status = &mut wait => {
        match status {
          Ok(status) => emit_parent(&context.events, NakProcessEvent::Exited {
            operation,
            success: status.success(),
            code: status.code(),
          }),
          Err(error) => emit_parent(&context.events, NakProcessEvent::IoError {
            operation,
            error: error.to_string(),
          }),
        }
        return;
      }
    }
  }
}

fn emit_parent(events: &broadcast::Sender<RelayEvent<NakProcessEvent>>, event: NakProcessEvent) {
  let _ = events.send(RelayEvent::Parent(event));
}
