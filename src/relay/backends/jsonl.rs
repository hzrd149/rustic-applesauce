//! Append-only JSONL relay backend.

use crate::event::{Event, Filter};
use crate::layered::{BoxEventStream, ParentSignal, Socket, SocketSendError};
use crate::nip01::{RelayCapabilities, RelayEvent, RelayMessage, ReqMode, TypedRelaySocket};
use futures_util::future::BoxFuture;
use futures_util::{Future, StreamExt};
use std::fmt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::BroadcastStream;

#[derive(Clone, Debug)]
/// Buffer and polling settings for an append-only JSONL backend.
pub struct JsonlConfig {
  /// Number of backend events retained for each subscriber.
  pub event_capacity: usize,
  /// Delay between checks for externally appended file data.
  pub tail_poll_interval: Duration,
}

impl Default for JsonlConfig {
  fn default() -> Self {
    Self {
      event_capacity: 256,
      tail_poll_interval: Duration::from_millis(250),
    }
  }
}

#[derive(Clone, Debug)]
/// Observable file lifecycle and diagnostic values retained by relay streams.
pub enum JsonlFileEvent {
  Idle,
  Scanning {
    operation: String,
    path: PathBuf,
  },
  Following {
    operation: String,
    offset: u64,
  },
  Appending {
    operation: String,
    path: PathBuf,
  },
  Appended {
    operation: String,
    bytes: usize,
  },
  Malformed {
    operation: String,
    line: u64,
    offset: u64,
    raw: String,
    error: String,
  },
  Reset {
    operation: String,
    path: PathBuf,
  },
  Failed {
    operation: String,
    error: String,
  },
  Finished {
    operation: String,
  },
  Cancelled {
    operation: String,
  },
  Lagged {
    missed: u64,
  },
  Stopped,
}

impl ParentSignal for JsonlFileEvent {
  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Failed { operation: id, .. }
      | Self::Finished { operation: id }
      | Self::Cancelled { operation: id } => id == operation,
      _ => false,
    }
  }
}

#[derive(Clone, Debug)]
/// Commands consumed by the JSONL backend driver.
pub enum JsonlCommand {
  Req {
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  },
  Close {
    id: String,
  },
  Event(Event),
  Shutdown,
}

#[derive(Clone)]
/// Cloneable typed relay socket backed by one JSONL event file.
pub struct JsonlSocket {
  commands: mpsc::Sender<JsonlCommand>,
  events: broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  stopped: Arc<AtomicBool>,
}

/// Explicit future that owns JSONL readers, tailers, and append operations.
pub struct JsonlDriver {
  future: Pin<Box<dyn Future<Output = Result<(), JsonlDriverError>> + Send>>,
}

impl Future for JsonlDriver {
  type Output = Result<(), JsonlDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal failure returned by the JSONL driver itself.
pub struct JsonlDriverError(pub String);

impl fmt::Display for JsonlDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for JsonlDriverError {}

/// Builds an append-only JSONL socket and its explicit driver.
///
/// Each complete line is one bare Nostr event. Finite requests scan the
/// current file; subscriptions continue tailing new complete lines.
pub fn jsonl_socket(path: impl AsRef<Path>, config: JsonlConfig) -> (JsonlSocket, JsonlDriver) {
  assert!(config.event_capacity > 0, "event capacity must be non-zero");
  assert!(
    !config.tail_poll_interval.is_zero(),
    "tail poll interval must be non-zero"
  );
  let (commands_tx, commands_rx) = mpsc::channel(64);
  let (events_tx, _) = broadcast::channel(config.event_capacity);
  let stopped = Arc::new(AtomicBool::new(false));
  let socket = JsonlSocket {
    commands: commands_tx,
    events: events_tx.clone(),
    stopped: stopped.clone(),
  };
  let runner = JsonlRunner {
    path: path.as_ref().to_path_buf(),
    poll_interval: config.tail_poll_interval,
    commands: commands_rx,
    events: events_tx,
    stopped,
  };
  let driver = JsonlDriver {
    future: Box::pin(runner.run()),
  };
  (socket, driver)
}

impl Socket for JsonlSocket {
  type Outbound = JsonlCommand;
  type Event = RelayEvent<JsonlFileEvent>;

  fn events(&self) -> BoxEventStream<Self::Event> {
    let initial = futures_util::stream::once(async { RelayEvent::Parent(JsonlFileEvent::Idle) });
    let live = BroadcastStream::new(self.events.subscribe()).map(|event| match event {
      Ok(event) => event,
      Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(missed)) => {
        RelayEvent::Parent(JsonlFileEvent::Lagged { missed })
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
        SocketSendError::Failed("JSONL command queue is full".into())
      }
      mpsc::error::TrySendError::Closed(_) => SocketSendError::Stopped,
    })
  }

  fn shutdown(&self) {
    self.stopped.store(true, Ordering::Release);
    let _ = self.commands.try_send(JsonlCommand::Shutdown);
  }
}

impl TypedRelaySocket for JsonlSocket {
  type ParentEvent = JsonlFileEvent;

  fn relay_events(&self) -> BoxEventStream<RelayEvent<Self::ParentEvent>> {
    self.events()
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxFuture<'static, Result<(), SocketSendError>> {
    self.send(JsonlCommand::Req { id, filters, mode })
  }

  fn close_req(&self, id: String) -> Result<(), SocketSendError> {
    self.try_send(JsonlCommand::Close { id })
  }

  fn send_event(&self, event: Event) -> BoxFuture<'static, Result<(), SocketSendError>> {
    self.send(JsonlCommand::Event(event))
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities {
      connection_epochs: false,
      eose: true,
      closed_reason: true,
      publish_ack: true,
      multiple_filters: true,
    }
  }

  fn shutdown(&self) {
    Socket::shutdown(self);
  }
}

struct JsonlRunner {
  path: PathBuf,
  poll_interval: Duration,
  commands: mpsc::Receiver<JsonlCommand>,
  events: broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  stopped: Arc<AtomicBool>,
}

impl JsonlRunner {
  async fn run(mut self) -> Result<(), JsonlDriverError> {
    let mut cancellations: std::collections::HashMap<String, oneshot::Sender<()>> =
      std::collections::HashMap::new();
    let mut tasks = tokio::task::JoinSet::new();
    while let Some(command) = self.commands.recv().await {
      match command {
        JsonlCommand::Shutdown => break,
        JsonlCommand::Close { id } => {
          if let Some(cancel) = cancellations.remove(&id) {
            let _ = cancel.send(());
          }
        }
        JsonlCommand::Req { id, filters, mode } => {
          if let Some(cancel) = cancellations.remove(&id) {
            let _ = cancel.send(());
          }
          let (cancel_tx, cancel_rx) = oneshot::channel();
          cancellations.insert(id.clone(), cancel_tx);
          tasks.spawn(run_reader(
            self.path.clone(),
            self.poll_interval,
            self.events.clone(),
            id,
            filters,
            mode,
            cancel_rx,
          ));
        }
        JsonlCommand::Event(event) => {
          tasks.spawn(append_event(self.path.clone(), self.events.clone(), event));
        }
      }
      while tasks.try_join_next().is_some() {}
      if self.stopped.load(Ordering::Acquire) {
        break;
      }
    }

    for (_, cancel) in cancellations {
      let _ = cancel.send(());
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    emit(&self.events, JsonlFileEvent::Stopped);
    Ok(())
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
  device: u64,
  inode: u64,
}

async fn run_reader(
  path: PathBuf,
  poll_interval: Duration,
  events: broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  id: String,
  filters: Vec<Filter>,
  mode: ReqMode,
  mut cancel: oneshot::Receiver<()>,
) {
  emit(
    &events,
    JsonlFileEvent::Scanning {
      operation: id.clone(),
      path: path.clone(),
    },
  );
  if let Err(error) = ensure_file(&path).await {
    fail_reader(&events, &id, error.to_string());
    return;
  }

  let mut offset = 0;
  let mut carry = Vec::new();
  let mut line = 0;
  let mut counts = vec![0usize; filters.len()];
  let mut identity = file_identity(&path).await.ok();
  if let Err(error) = read_available(
    &path,
    &events,
    &id,
    &filters,
    &mut counts,
    &mut offset,
    &mut carry,
    &mut line,
  )
  .await
  {
    fail_reader(&events, &id, error.to_string());
    return;
  }
  let _ = events.send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }));
  if mode == ReqMode::Request {
    emit(&events, JsonlFileEvent::Finished { operation: id });
    return;
  }
  emit(
    &events,
    JsonlFileEvent::Following {
      operation: id.clone(),
      offset,
    },
  );

  loop {
    tokio::select! {
      _ = &mut cancel => {
        emit(&events, JsonlFileEvent::Cancelled { operation: id });
        return;
      }
      _ = tokio::time::sleep(poll_interval) => {}
    }
    let metadata = match tokio::fs::metadata(&path).await {
      Ok(metadata) => metadata,
      Err(error) => {
        fail_reader(&events, &id, error.to_string());
        return;
      }
    };
    let current_identity = FileIdentity {
      device: metadata.dev(),
      inode: metadata.ino(),
    };
    if identity.is_some_and(|previous| previous != current_identity) || metadata.len() < offset {
      emit(
        &events,
        JsonlFileEvent::Reset {
          operation: id.clone(),
          path: path.clone(),
        },
      );
      identity = Some(current_identity);
      offset = 0;
      carry.clear();
      line = 0;
      counts.fill(0);
    }
    if let Err(error) = read_available(
      &path,
      &events,
      &id,
      &filters,
      &mut counts,
      &mut offset,
      &mut carry,
      &mut line,
    )
    .await
    {
      fail_reader(&events, &id, error.to_string());
      return;
    }
  }
}

#[allow(clippy::too_many_arguments)]
async fn read_available(
  path: &Path,
  events: &broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  operation: &str,
  filters: &[Filter],
  counts: &mut [usize],
  offset: &mut u64,
  carry: &mut Vec<u8>,
  line_number: &mut u64,
) -> std::io::Result<()> {
  let mut file = tokio::fs::File::open(path).await?;
  file.seek(std::io::SeekFrom::Start(*offset)).await?;
  let mut bytes = Vec::new();
  file.read_to_end(&mut bytes).await?;
  *offset += bytes.len() as u64;
  carry.extend(bytes);

  let complete = carry.iter().rposition(|byte| *byte == b'\n');
  let Some(last_newline) = complete else {
    return Ok(());
  };
  let complete = carry.drain(..=last_newline).collect::<Vec<_>>();
  let mut record_offset = *offset - carry.len() as u64 - complete.len() as u64;
  for raw in complete[..complete.len() - 1].split(|byte| *byte == b'\n') {
    *line_number += 1;
    if raw.is_empty() {
      record_offset += 1;
      continue;
    }
    let text = String::from_utf8_lossy(raw).into_owned();
    match serde_json::from_slice::<Event>(raw) {
      Ok(event) => {
        let mut matched = filters.is_empty();
        for (index, filter) in filters.iter().enumerate() {
          let available = filter.limit.is_none_or(|limit| counts[index] < limit);
          if available && filter.matches(&event) {
            counts[index] += 1;
            matched = true;
          }
        }
        if matched {
          let _ = events.send(RelayEvent::Message(RelayMessage::Event {
            id: operation.to_owned(),
            event,
          }));
        }
      }
      Err(error) => emit(
        events,
        JsonlFileEvent::Malformed {
          operation: operation.to_owned(),
          line: *line_number,
          offset: record_offset,
          raw: text,
          error: error.to_string(),
        },
      ),
    }
    record_offset += raw.len() as u64 + 1;
  }
  Ok(())
}

async fn append_event(
  path: PathBuf,
  events: broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  event: Event,
) {
  let operation = event.id.clone();
  emit(
    &events,
    JsonlFileEvent::Appending {
      operation: operation.clone(),
      path: path.clone(),
    },
  );
  let result = append_line(&path, &event).await;
  match result {
    Ok(bytes) => {
      emit(
        &events,
        JsonlFileEvent::Appended {
          operation: operation.clone(),
          bytes,
        },
      );
      let _ = events.send(RelayEvent::Message(RelayMessage::Ok {
        event_id: operation.clone(),
        accepted: true,
        message: "appended to JSONL file".into(),
      }));
      emit(&events, JsonlFileEvent::Finished { operation });
    }
    Err(error) => {
      let _ = events.send(RelayEvent::Message(RelayMessage::Ok {
        event_id: operation.clone(),
        accepted: false,
        message: error.to_string(),
      }));
      emit(
        &events,
        JsonlFileEvent::Failed {
          operation,
          error: error.to_string(),
        },
      );
    }
  }
}

async fn append_line(path: &Path, event: &Event) -> std::io::Result<usize> {
  let encoded = serde_json::to_vec(event).map_err(std::io::Error::other)?;
  let needs_separator = match tokio::fs::metadata(path).await {
    Ok(metadata) if metadata.len() > 0 => {
      let mut file = tokio::fs::File::open(path).await?;
      file.seek(std::io::SeekFrom::End(-1)).await?;
      let mut last = [0];
      file.read_exact(&mut last).await?;
      last[0] != b'\n'
    }
    _ => false,
  };
  let mut file = tokio::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(path)
    .await?;
  let mut line = Vec::with_capacity(encoded.len() + 2);
  if needs_separator {
    line.push(b'\n');
  }
  line.extend(encoded);
  line.push(b'\n');
  file.write_all(&line).await?;
  file.flush().await?;
  Ok(line.len())
}

async fn ensure_file(path: &Path) -> std::io::Result<()> {
  tokio::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(path)
    .await
    .map(|_| ())
}

async fn file_identity(path: &Path) -> std::io::Result<FileIdentity> {
  let metadata = tokio::fs::metadata(path).await?;
  Ok(FileIdentity {
    device: metadata.dev(),
    inode: metadata.ino(),
  })
}

fn fail_reader(
  events: &broadcast::Sender<RelayEvent<JsonlFileEvent>>,
  operation: &str,
  error: String,
) {
  let _ = events.send(RelayEvent::Message(RelayMessage::Closed {
    id: operation.to_owned(),
    message: error.clone(),
  }));
  emit(
    events,
    JsonlFileEvent::Failed {
      operation: operation.to_owned(),
      error: error.clone(),
    },
  );
}

fn emit(events: &broadcast::Sender<RelayEvent<JsonlFileEvent>>, event: JsonlFileEvent) {
  let _ = events.send(RelayEvent::Parent(event));
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::layered::{MultiplexParent, MultiplexSocket};
  use crate::nip01::{PublishEvent, Relay, ReqEvent};
  use futures_util::StreamExt;
  use std::sync::atomic::{AtomicU64, Ordering};

  static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

  fn path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
      "nostr-streams-jsonl-{}-{}-{name}",
      std::process::id(),
      NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
  }

  fn event(id: &str, kind: u64) -> Event {
    Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at: 1,
      kind,
      tags: vec![],
      content: format!("event {id}"),
      sig: "signature".into(),
    }
  }

  #[tokio::test]
  async fn publish_appends_and_finite_request_reads_in_file_order() {
    let path = path("roundtrip.jsonl");
    let (socket, driver) = jsonl_socket(&path, JsonlConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(MultiplexSocket::new(socket));

    for expected in [event("one", 1), event("two", 2)] {
      let publish = relay.publish(expected);
      assert!(
        publish
          .any(|item| async move { matches!(item, PublishEvent::Ok { accepted: true, .. }) })
          .await
      );
    }

    let mut request = relay.request(vec![Filter::default()]);
    let mut ids = Vec::new();
    let mut eose = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::Event(event) => ids.push(event.id),
        ReqEvent::Eose => eose = true,
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert_eq!(ids, ["one", "two"]);
    assert!(eose);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    let _ = std::fs::remove_file(path);
  }

  #[tokio::test]
  async fn subscription_tails_external_appends() {
    let path = path("tail.jsonl");
    tokio::fs::write(
      &path,
      format!("{}\n", serde_json::to_string(&event("old", 1)).unwrap()),
    )
    .await
    .unwrap();
    let config = JsonlConfig {
      tail_poll_interval: Duration::from_millis(10),
      ..JsonlConfig::default()
    };
    let (socket, driver) = jsonl_socket(&path, config);
    let driver = tokio::spawn(driver);
    let relay = Relay::new(MultiplexSocket::new(socket));
    let mut subscription = relay.req(vec![Filter::default()]);
    while !matches!(subscription.next().await, Some(ReqEvent::Eose)) {}

    let mut file = tokio::fs::OpenOptions::new()
      .append(true)
      .open(&path)
      .await
      .unwrap();
    file
      .write_all(format!("{}\n", serde_json::to_string(&event("new", 1)).unwrap()).as_bytes())
      .await
      .unwrap();
    file.flush().await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(1), async {
      loop {
        if let Some(ReqEvent::Event(event)) = subscription.next().await
          && event.id == "new"
        {
          return true;
        }
      }
    })
    .await
    .unwrap();
    assert!(received);
    drop(subscription);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    let _ = std::fs::remove_file(path);
  }

  #[tokio::test]
  async fn malformed_line_is_a_parent_value_and_scanning_continues() {
    let path = path("malformed.jsonl");
    let valid = serde_json::to_string(&event("valid", 1)).unwrap();
    tokio::fs::write(&path, format!("not-json\n{valid}\n"))
      .await
      .unwrap();
    let (socket, driver) = jsonl_socket(&path, JsonlConfig::default());
    let driver = tokio::spawn(driver);
    let relay = Relay::new(MultiplexSocket::new(socket));
    let mut request = relay.request(vec![Filter::default()]);
    let mut malformed = false;
    let mut valid = false;
    while let Some(item) = request.next().await {
      match item {
        ReqEvent::Parent(MultiplexParent::Source(JsonlFileEvent::Malformed { .. })) => {
          malformed = true
        }
        ReqEvent::Event(event) if event.id == "valid" => valid = true,
        ReqEvent::Completed => break,
        _ => {}
      }
    }
    assert!(malformed && valid);

    relay.shutdown();
    driver.await.unwrap().unwrap();
    let _ = std::fs::remove_file(path);
  }
}
