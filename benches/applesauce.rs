use std::{
  collections::BTreeMap,
  hint::black_box,
  iter::repeat_with,
  sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
  },
  time::Instant,
};

use rustic_applesauce::{
  Event, Filter,
  helpers::compile_filter,
  rx::{self, ObservableExt, Observer, Subject, Termination},
  store::{EventStore, EventStoreOptions},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
struct Profile {
  warmup: usize,
  samples: usize,
}

#[derive(Deserialize)]
struct Workload {
  profiles: BTreeMap<String, Profile>,
  event_count: usize,
  scan_passes: usize,
  queries: usize,
  stream_count: u64,
  subscribers: usize,
  watch_stride: usize,
  epoch: u64,
  kinds: Vec<u64>,
  languages: Vec<String>,
  topics: Vec<String>,
  filter: Filter,
  timeline: Vec<Filter>,
  input_sha256: String,
  matched_ids_sha256: String,
  timeline_ids_sha256: String,
  checksums: BTreeMap<String, u64>,
}

fn ids_digest<'a>(events: impl IntoIterator<Item = &'a Event>) -> String {
  let mut digest = Sha256::new();
  for event in events {
    digest.update(&event.id);
  }
  hex::encode(digest.finalize())
}

impl Workload {
  fn events(&self) -> Vec<Event> {
    (0..self.event_count)
      .map(|i| Event {
        id: format!("{:064x}", i + 1),
        pubkey: format!("{:064x}", i % 127 + 1),
        created_at: self.epoch + (i * 2053 % self.event_count) as u64,
        kind: self.kinds[i % self.kinds.len()],
        tags: vec![
          vec!["t".into(), "nostr".into()],
          vec!["t".into(), self.languages[i % self.languages.len()].clone()],
          vec!["t".into(), self.topics[i % self.topics.len()].clone()],
        ],
        content: format!("entry {i}"),
        sig: "0".repeat(128),
      })
      .collect()
  }

  fn scan(&self, events: &[Event], matches: impl Fn(&Event) -> bool) -> u64 {
    let mut checksum = 0;
    for _ in 0..self.scan_passes {
      for event in black_box(events) {
        if matches(event) {
          checksum += event.created_at;
        }
      }
    }
    checksum
  }

  fn pipeline(&self) -> u64 {
    let output = Arc::new(AtomicU64::default());
    let result = output.clone();
    let input = rx::from_iter(0..self.stream_count)
      .map(|i| (!i.is_multiple_of(3)).then_some(i))
      .into_cloneable_boxed();
    let _subscription = rx::defined(input)
      .map(|i| i * 2 + 1)
      .reduce(0, |sum, i| sum + i)
      .subscribe_with_callback(
        move |sum| result.store(sum, Ordering::Relaxed),
        |end| assert_eq!(end, Termination::Completed),
      );
    output.load(Ordering::Relaxed)
  }

  fn fanout(&self) -> u64 {
    let mut subject = Subject::<u64>::shared();
    let total = Arc::new(AtomicU64::default());
    let _subscriptions: Vec<_> = repeat_with(|| {
      let total = total.clone();
      subject
        .clone()
        .reduce(0, |sum, i| sum + i + 1)
        .subscribe_with_callback(
          move |sum| {
            total.fetch_add(sum, Ordering::Relaxed);
          },
          |end| assert_eq!(end, Termination::Completed),
        )
    })
    .take(self.subscribers)
    .collect();
    for i in 0..self.event_count as u64 {
      let _ = subject.on_next(i);
    }
    subject.on_termination(Termination::Completed);
    total.load(Ordering::Relaxed)
  }
}

struct Run<'a> {
  profile: &'a Profile,
  checksums: &'a BTreeMap<String, u64>,
}

impl Run<'_> {
  // Setup and disposal are outside each sample. A cold subscription still
  // pays its normal cost to clone the owned input for a replayable source.
  fn measure<T>(
    &self,
    name: &'static str,
    setup: impl Fn() -> T,
    run: impl Fn(&mut T) -> u64,
  ) -> (&'static str, Value) {
    let mut nanos = Vec::new();
    for _ in 0..self.profile.warmup + self.profile.samples {
      let mut state = setup();
      let start = Instant::now();
      let checksum = black_box(run(&mut state));
      nanos.push(start.elapsed().as_nanos());
      assert_eq!(checksum, self.checksums[name], "{name} result mismatch");
    }
    (
      name,
      json!({ "checksum": self.checksums[name], "ns": &nanos[self.profile.warmup..] }),
    )
  }
}

struct Batch {
  store: EventStore,
  events: Vec<Event>,
}

impl Batch {
  fn new(events: &[Event]) -> Self {
    // All inputs are synthetic. Both stores use an always-accept verifier.
    Self {
      store: EventStore::with_options(EventStoreOptions {
        verify_event: Some(Arc::new(|_| true)),
        ..Default::default()
      }),
      events: events.to_vec(),
    }
  }

  fn insert(&mut self) -> u64 {
    self
      .events
      .drain(..)
      .map(|event| self.store.add(event).expect("fixture rejected").created_at)
      .sum()
  }

  fn watched(events: &[Event], w: &Workload) -> (Self, Vec<rx::Subscription>, Arc<AtomicU64>) {
    let batch = Self::new(events);
    let received = Arc::new(AtomicU64::default());
    let epoch = w.epoch;
    let observers = events
      .iter()
      .step_by(w.watch_stride)
      .enumerate()
      .map(|(i, event)| {
        let output = received.clone();
        batch.store.event(&event.id).subscribe_with_callback(
          move |event| {
            if let Some(event) = event {
              output.fetch_add(
                (i as u64 + 1) * (event.created_at - epoch + 1),
                Ordering::Relaxed,
              );
            }
          },
          drop,
        )
      })
      .collect();
    (batch, observers, received)
  }

  fn deduplicate(&mut self) -> u64 {
    let output = Arc::new(AtomicU64::default());
    let result = output.clone();
    let source = rx::from_iter(std::mem::take(&mut self.events));
    let _subscription = rx::map_events_to_store(source, self.store.clone(), true)
      .reduce(0, |sum, event| sum + event.created_at)
      .subscribe_with_callback(
        move |sum| result.store(sum, Ordering::Relaxed),
        |end| assert_eq!(end, Termination::Completed),
      );
    output.load(Ordering::Relaxed)
  }
}

impl Drop for Batch {
  fn drop(&mut self) {
    self.store.dispose();
  }
}

fn main() {
  let w: Workload =
    serde_json::from_str(include_str!("../tools/parity/bench/workload.json")).unwrap();
  // Cargo passes --bench for a benchmark run. Tests use the shared single-pass profile.
  let command = std::env::args().nth(1).unwrap_or_default();
  let run = Run {
    profile: w
      .profiles
      .get(command.trim_start_matches('-'))
      .unwrap_or(&w.profiles["smoke"]),
    checksums: &w.checksums,
  };
  let events = w.events();
  let input = hex::encode(Sha256::digest(serde_json::to_vec(&events).unwrap()));
  assert_eq!(input, w.input_sha256);
  let compiled = compile_filter::<Event>(&w.filter);
  assert_eq!(
    ids_digest(events.iter().filter(|e| w.filter.matches(e))),
    w.matched_ids_sha256
  );
  assert_eq!(
    ids_digest(events.iter().filter(|e| compiled(e))),
    w.matched_ids_sha256
  );
  let mut database = Batch::new(&events);
  assert_eq!(database.insert(), w.checksums["add"]);
  let timeline = || database.store.get_timeline(&w.timeline);
  assert_eq!(ids_digest(&timeline()), w.timeline_ids_sha256);
  let pairs: Vec<_> = events.iter().flat_map(|e| [e.clone(), e.clone()]).collect();

  let results = BTreeMap::from([
    run.measure(
      "matchFilter",
      || (),
      |_| w.scan(&events, |e| w.filter.matches(e)),
    ),
    run.measure("compileFilter", || (), |_| w.scan(&events, &compiled)),
    run.measure("defined", || (), |_| w.pipeline()),
    run.measure("subject", || (), |_| w.fanout()),
    run.measure("add", || Batch::new(&events), Batch::insert),
    run.measure(
      "event",
      || Batch::watched(&events, &w),
      |(batch, _, received)| batch.insert() + received.load(Ordering::Relaxed),
    ),
    run.measure(
      "mapEventsToStore",
      || Batch::new(&pairs),
      Batch::deduplicate,
    ),
    run.measure(
      "getTimeline",
      || (),
      |_| {
        let mut checksum = 0;
        for _ in 0..w.queries {
          for (i, event) in timeline().iter().enumerate() {
            checksum += (i as u64 + 1) * (event.created_at - w.epoch);
          }
        }
        checksum
      },
    ),
  ]);
  println!("{}", json!({ "input_sha256": input, "results": results }));
}
