use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio::{
  sync::{OwnedSemaphorePermit, Semaphore},
  time::Instant,
};

pub(super) enum ProgressAction {
  Publish(Value),
  Event(Value),
  Response(Value),
}

struct Transfer {
  _slot: OwnedSemaphorePermit,
  start: u64,
  accepted: bool,
  chunks: BTreeMap<u64, String>,
  total_chunks: usize,
  total_bytes: usize,
  received: usize,
  digest: String,
}

impl Transfer {
  fn start(frame: &Value, start: u64, slots: &Arc<Semaphore>) -> Option<Self> {
    let count = frame["totalChunks"].as_u64()?;
    let size = frame["totalBytes"].as_u64()?;
    let digest = frame["digest"].as_str()?;
    if frame["completionMode"] != "render"
      || digest.is_empty()
      || !(1..=10_000).contains(&count)
      || !(1..=104_857_600).contains(&size)
      || start > 9_007_199_254_740_990 - count
    {
      return None;
    }
    Some(Self {
      _slot: slots.clone().try_acquire_owned().ok()?,
      start,
      accepted: false,
      chunks: BTreeMap::new(),
      total_chunks: count as usize,
      total_bytes: size as usize,
      received: 0,
      digest: digest.strip_prefix("sha256:").unwrap_or(digest).into(),
    })
  }

  fn assemble(&self, end: u64) -> Option<Value> {
    let offset = end.checked_sub(self.start + self.total_chunks as u64)?;
    if (offset != 1 && !(offset == 2 && self.accepted))
      || self.chunks.len() != self.total_chunks
      || self.received != self.total_bytes
    {
      return None;
    }
    let mut payload = String::with_capacity(self.total_bytes);
    for position in self.start + offset..end {
      payload.push_str(self.chunks.get(&position)?);
    }
    if hex::encode(Sha256::digest(payload.as_bytes())) != self.digest {
      return None;
    }
    serde_json::from_str(&payload).ok()
  }
}

struct Stream {
  last: u64,
  next_index: u64,
  buffered: BTreeMap<u64, Value>,
  buffered_units: usize,
  nonce: Option<String>,
  last_seen: Instant,
  local: u64,
}

impl Stream {
  fn chunk(&mut self, progress: u64, message: Value) -> Result<Vec<ProgressAction>, &'static str> {
    let cvm = &message["params"]["cvm"];
    let Some(index) = cvm["chunkIndex"]
      .as_u64()
      .filter(|n| *n <= 9_007_199_254_740_991)
    else {
      return Err("malformed chunk");
    };
    let units = cvm["data"]
      .as_str()
      .ok_or("malformed chunk")?
      .encode_utf16()
      .count();
    if index < self.next_index {
      return Ok(vec![]);
    }
    if let Some(previous) = self.buffered.get(&index) {
      return if previous == &message {
        Ok(vec![])
      } else {
        Err("conflicting duplicate chunk")
      };
    }
    if progress <= self.last {
      return Err("non-monotonic progress");
    }
    if index > self.next_index
      && (self.buffered.len() >= 256 || self.buffered_units + units > 8 * 1024 * 1024)
    {
      return Err("gap buffer exhausted");
    }
    self.buffered_units += units;
    self.buffered.insert(index, message);
    self.last_seen = Instant::now();
    let mut ready = Vec::new();
    while let Some(next) = self.buffered.remove(&self.next_index) {
      let progress = next["params"]["progress"].as_u64().unwrap_or_default();
      if progress <= self.last {
        return Err("non-monotonic chunk order");
      }
      self.last = progress;
      self.next_index += 1;
      self.buffered_units -= next["params"]["cvm"]["data"]
        .as_str()
        .unwrap_or_default()
        .encode_utf16()
        .count();
      ready.push(ProgressAction::Event(next));
    }
    Ok(ready)
  }

  fn control(&mut self, token: &Value, mut frame: Value) -> ProgressAction {
    self.local += 1;
    frame["type"] = json!("open-stream");
    ProgressAction::Publish(
      json!({"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":token,"progress":self.local,"cvm":frame}}),
    )
  }
}

pub(super) struct Progress {
  token: Option<Value>,
  slots: Arc<Semaphore>,
  transfer: Option<Transfer>,
  stream: Option<Stream>,
  ended: bool,
  idle: Duration,
  probe: Duration,
}

impl Progress {
  pub fn new(options: &KehtoCvmOptions, token: Option<Value>, slots: Arc<Semaphore>) -> Self {
    let timeout = |raw: u64| Duration::from_millis(raw.clamp(1, 300_000));
    Self {
      token,
      slots,
      transfer: None,
      stream: None,
      ended: false,
      idle: timeout(options.stream_idle_timeout_ms.unwrap_or(30_000)),
      probe: timeout(options.stream_probe_timeout_ms.unwrap_or(10_000)),
    }
  }

  pub async fn tick(&self) {
    if let Some(stream) = &self.stream {
      let delay = if stream.nonce.is_some() {
        self.probe
      } else {
        self.idle
      };
      tokio::time::sleep_until(stream.last_seen + delay).await;
    } else {
      std::future::pending::<()>().await;
    }
  }

  fn transfer(&mut self, frame: &Value, progress: u64) -> Vec<ProgressAction> {
    if frame["frameType"] == "start" {
      self.transfer = None;
      self.transfer = Transfer::start(frame, progress, &self.slots);
    } else if let Some(transfer) = &mut self.transfer {
      match frame["frameType"].as_str() {
        Some("accept") if progress == transfer.start + 1 => transfer.accepted = true,
        Some("abort" | "accept") => self.transfer = None,
        Some("chunk") => {
          if let Some(data) = frame["data"].as_str()
            && progress > transfer.start
            && !transfer.chunks.contains_key(&progress)
          {
            transfer.received += data.len();
            if transfer.received > transfer.total_bytes
              || transfer.chunks.len() >= transfer.total_chunks
            {
              self.transfer = None;
            } else {
              transfer.chunks.insert(progress, data.to_string());
            }
          }
        }
        Some("end") => {
          let payload = transfer.assemble(progress);
          self.transfer = None;
          if let Some(response) = payload {
            return vec![ProgressAction::Response(response)];
          }
        }
        _ => {}
      }
    }
    vec![]
  }

  fn abort(&mut self, reason: &str) -> Vec<ProgressAction> {
    self.ended = true;
    let Some(mut stream) = self.stream.take() else {
      return vec![];
    };
    vec![stream.control(
      &self.token.clone().unwrap_or_default(),
      json!({"frameType":"abort","reason":reason}),
    )]
  }

  fn stream(&mut self, message: Value, progress: u64) -> Vec<ProgressAction> {
    let frame = &message["params"]["cvm"];
    let kind = frame["frameType"].as_str().unwrap_or_default();
    if self.ended {
      return vec![];
    }
    let Some(stream) = &mut self.stream else {
      if kind != "start" {
        return vec![];
      }
      self.stream = Some(Stream {
        last: progress,
        next_index: 0,
        buffered: BTreeMap::new(),
        buffered_units: 0,
        nonce: None,
        last_seen: Instant::now(),
        local: 0,
      });
      return vec![ProgressAction::Event(message)];
    };
    if kind == "chunk" {
      return match stream.chunk(progress, message) {
        Ok(values) => values,
        Err(reason) => self.abort(reason),
      };
    }
    let nonce = frame["nonce"].as_str();
    if kind == "start" {
      return self.abort("duplicate start");
    }
    if kind == "ping" && nonce.is_none_or(|v| v.len() > 64)
      || kind == "pong" && (stream.nonce.is_none() || nonce != stream.nonce.as_deref())
    {
      return vec![];
    }
    if !matches!(kind, "accept" | "ping" | "pong" | "abort" | "close") {
      return vec![];
    }
    if progress <= stream.last {
      return self.abort("non-monotonic progress");
    }
    stream.last = progress;
    stream.last_seen = Instant::now();
    match kind {
      "ping" => vec![stream.control(
        &message["params"]["progressToken"],
        json!({"frameType":"pong","nonce":nonce}),
      )],
      "pong" => {
        stream.nonce = None;
        vec![]
      }
      "close" | "abort" => {
        if kind == "close"
          && (!stream.buffered.is_empty()
            || frame.get("lastChunkIndex").is_some_and(|n| {
              n.as_u64().and_then(|n| n.checked_add(1)) != Some(stream.next_index)
            }))
        {
          return self.abort("close with unresolved chunk gaps");
        }
        self.stream = None;
        self.ended = true;
        vec![ProgressAction::Event(message)]
      }
      _ => vec![ProgressAction::Event(message)],
    }
  }

  pub fn process(&mut self, message: Value) -> Vec<ProgressAction> {
    if message.is_null()
      && let Some(stream) = &mut self.stream
    {
      if stream.nonce.is_some() {
        return self.abort("probe timeout");
      }
      let nonce = format!("cvm-ping-{:016x}", rand::random::<u64>());
      stream.last_seen = Instant::now();
      stream.nonce = Some(nonce.clone());
      return vec![stream.control(
        &self.token.clone().unwrap_or_default(),
        json!({"frameType":"ping","nonce":nonce}),
      )];
    }
    if !typed_progress(&message) {
      return vec![ProgressAction::Response(message)];
    }
    let params = &message["params"];
    if self.token.is_none() || self.token.as_ref() != params.get("progressToken") {
      return vec![];
    }
    let Some(progress) = params["progress"]
      .as_u64()
      .filter(|p| *p <= 9_007_199_254_740_991)
    else {
      return vec![];
    };
    if params["cvm"]["type"] == "oversized-transfer" {
      self.transfer(&params["cvm"], progress)
    } else {
      self.stream(message, progress)
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use ProgressAction::*;

  fn progress() -> Progress {
    Progress::new(
      &KehtoCvmOptions {
        stream_idle_timeout_ms: Some(1),
        stream_probe_timeout_ms: Some(1),
        ..Default::default()
      },
      Some(json!("token")),
      Arc::new(Semaphore::new(1)),
    )
  }

  fn frame(progress: u64, kind: &str, mut cvm: Value) -> Value {
    cvm["type"] = json!(kind);
    json!({"method":"notifications/progress","params":{"progress":progress,"progressToken":"token","cvm":cvm}})
  }
  fn transfer(progress: u64, cvm: Value) -> Value {
    frame(progress, "oversized-transfer", cvm)
  }
  fn stream(progress: u64, cvm: Value) -> Value {
    frame(progress, "open-stream", cvm)
  }

  #[test]
  fn kehto_cvm_oversized_progress_requires_matching_token_length_digest_and_contiguous_chunks() {
    let mut p = progress();
    let data = r#"{"id":"123","result":true}"#;
    let digest = hex::encode(Sha256::digest(data));
    assert!(
      p.process(transfer(0, json!({"frameType":"chunk","data":"late"})))
        .is_empty()
    );
    let start = transfer(
      1,
      json!({"frameType":"start","totalBytes":data.len(),"totalChunks":2,"digest":format!("sha256:{digest}"),"completionMode":"render"}),
    );
    let mut wrong = start.clone();
    wrong["params"]["progressToken"] = json!("wrong");
    assert!(p.process(wrong).is_empty());
    assert!(p.transfer.is_none());
    let mut invalid = start.clone();
    invalid["params"]["progress"] = json!(-1);
    assert!(p.process(invalid).is_empty());
    for accepted in [false, true] {
      p.process(start.clone());
      let offset = if accepted {
        p.process(transfer(2, json!({"frameType":"accept"})));
        1
      } else {
        0
      };
      p.process(transfer(
        3 + offset,
        json!({"frameType":"chunk","data":&data[8..]}),
      ));
      p.process(transfer(
        2 + offset,
        json!({"frameType":"chunk","data":&data[..8]}),
      ));
      assert!(
        matches!(p.process(transfer(4+offset,json!({"frameType":"end"}))).as_slice(),[Response(value)] if value["result"]==true)
      );
      assert!(p.transfer.is_none());
    }
    for (name, value) in [
      ("totalChunks", Value::Null),
      ("totalBytes", Value::Null),
      ("digest", Value::Null),
      ("totalChunks", json!(0)),
      ("totalBytes", json!(0)),
      ("completionMode", json!("bad")),
      ("digest", json!("")),
    ] {
      let mut invalid = start.clone();
      invalid["params"]["cvm"][name] = value;
      p.process(invalid);
      assert!(p.transfer.is_none());
    }
    for bad in [
      json!({"frameType":"abort"}),
      json!({"frameType":"accept"}),
      json!({"frameType":"chunk","data":"x".repeat(100)}),
      json!({"frameType":"end"}),
    ] {
      p.process(start.clone());
      p.process(transfer(4, bad));
      assert!(p.transfer.is_none());
    }
    let slot = p.slots.clone().try_acquire_owned().unwrap();
    p.process(start.clone());
    assert!(p.transfer.is_none());
    drop(slot);
    p.process(start.clone());
    p.process(transfer(2, json!({"frameType":"end"})));
    assert!(p.transfer.is_none());
    p.process(start.clone());
    for i in [3, 5] {
      p.process(transfer(
        i,
        json!({"frameType":"chunk","data":"x".repeat(data.len()/2)}),
      ));
    }
    assert!(
      p.process(transfer(4, json!({"frameType":"end"})))
        .is_empty()
    );
    assert!(p.transfer.is_none());
    p.process(start);
    p.process(transfer(2, json!({"frameType":"unknown"})));
    p.process(transfer(2, json!({"frameType":"chunk"})));
    for i in [2, 3] {
      p.process(transfer(
        i,
        json!({"frameType":"chunk","data":"x".repeat(data.len()/2)}),
      ));
    }
    assert!(
      p.process(transfer(4, json!({"frameType":"end"})))
        .is_empty()
    );
    assert_eq!(p.slots.available_permits(), 1);
  }

  fn begin() -> Progress {
    let mut p = progress();
    assert!(matches!(
      p.process(stream(0, json!({"frameType":"start"})))
        .as_slice(),
      [Event(_)]
    ));
    p
  }

  fn chunk(progress: u64, index: u64) -> Value {
    stream(
      progress,
      json!({"frameType":"chunk","chunkIndex":index,"data":"bytes"}),
    )
  }

  #[tokio::test(start_paused = true)]
  async fn kehto_cvm_open_stream_orders_buffers_and_observes_probe_deadlines() {
    let mut p = progress();
    assert!(p.process(chunk(1, 0)).is_empty());
    p = begin();
    assert!(matches!(
      p.process(stream(1, json!({"frameType":"accept"})))
        .as_slice(),
      [Event(_)]
    ));
    assert!(p.process(chunk(3, 1)).is_empty());
    assert!(p.process(chunk(3, 1)).is_empty());
    assert!(
      matches!(p.process(chunk(2,0)).as_slice(),[Event(first),Event(second)] if first["params"]["progress"]==2&&second["params"]["progress"]==3)
    );
    assert!(p.process(chunk(2, 0)).is_empty());
    assert!(
      p.process(stream(
        4,
        json!({"frameType":"ping","nonce":"a".repeat(65)})
      ))
      .is_empty()
    );
    assert!(
      matches!(p.process(stream(4,json!({"frameType":"ping","nonce":"ok"}))).as_slice(),[Publish(msg)] if msg["params"]["cvm"]["frameType"]=="pong")
    );
    p.tick().await;
    let sent = p.process(Value::Null);
    let nonce = p.stream.as_ref().unwrap().nonce.clone().unwrap();
    assert!(matches!(sent.as_slice(),[Publish(ping)] if ping["params"]["cvm"]["nonce"] == nonce));
    assert!(
      p.process(stream(5, json!({"frameType":"pong","nonce":"unknown"})))
        .is_empty()
    );
    assert!(
      p.process(stream(5, json!({"frameType":"pong","nonce":nonce})))
        .is_empty()
    );
    assert!(
      p.process(stream(6, json!({"frameType":"unknown"})))
        .is_empty()
    );
    assert!(matches!(
      p.process(stream(6, json!({"frameType":"close","lastChunkIndex":1})))
        .as_slice(),
      [Event(_)]
    ));
    assert!(p.process(chunk(7, 2)).is_empty());
    let mut p = begin();
    p.tick().await;
    p.process(Value::Null);
    p.tick().await;
    assert!(
      matches!(p.process(Value::Null).as_slice(),[Publish(msg)] if msg["params"]["cvm"]["reason"]=="probe timeout")
    );
  }

  #[test]
  fn kehto_cvm_invalid_stream_order_sends_abort_and_releases_buffered_data() {
    for messages in [
      vec![stream(2, json!({"frameType":"start"}))],
      vec![stream(2, json!({"frameType":"chunk"}))],
      vec![stream(2, json!({"frameType":"chunk","chunkIndex":0}))],
      vec![stream(0, json!({"frameType":"accept"}))],
      vec![chunk(0, 0)],
      vec![chunk(2, 1), chunk(3, 1)],
      vec![chunk(1, 1), chunk(2, 0)],
      vec![chunk(2, 1), stream(3, json!({"frameType":"close"}))],
      vec![stream(1, json!({"frameType":"close","lastChunkIndex":8}))],
    ] {
      let mut p = begin();
      let actions: Vec<_> = messages
        .into_iter()
        .flat_map(|message| p.process(message))
        .collect();
      assert!(
        matches!(actions.as_slice(),[Publish(msg)] if msg["params"]["cvm"]["frameType"]=="abort")
      );
      assert!(p.stream.is_none());
      assert!(p.abort("already closed").is_empty());
    }
    let mut p = begin();
    for index in 1..=256 {
      assert!(p.process(chunk(index, index)).is_empty());
    }
    assert!(matches!(
      p.process(chunk(257, 257)).as_slice(),
      [Publish(_)]
    ));
  }
}
