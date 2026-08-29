use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use nostr_streams::{Event, EventMemory, Filter};
use std::collections::HashMap;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::Arc;

fn event_memory(criterion: &mut Criterion) {
  let mut group = criterion.benchmark_group("event-memory-query");

  for size in [1_000, 10_000, 50_000, 100_000] {
    let events = make_events(size);
    let mut memory = EventMemory::new(
      NonZeroUsize::new(size).unwrap(),
      NonZeroUsize::new(256).unwrap(),
    );
    for event in &events {
      memory.add(event.clone());
    }

    let selective = vec![Filter {
      authors: Some(vec!["author-0004".into()]),
      kinds: Some(vec![1]),
      limit: Some(100),
      ..Filter::default()
    }];
    let nip91 = vec![Filter {
      kinds: Some(vec![1]),
      tags: HashMap::from([("&t".into(), vec!["topic-02".into(), "even".into()])]),
      limit: Some(100),
      ..Filter::default()
    }];
    let nip91_all = vec![Filter {
      kinds: Some(vec![1]),
      tags: HashMap::from([("&t".into(), vec!["topic-02".into(), "even".into()])]),
      ..Filter::default()
    }];
    let broad = vec![Filter {
      kinds: Some(vec![1]),
      limit: Some(20),
      ..Filter::default()
    }];

    for (name, filters) in [
      ("author-kind", selective),
      ("nip91-limited", nip91),
      ("nip91-all", nip91_all),
      ("broad-limited", broad),
    ] {
      group.bench_with_input(
        BenchmarkId::new(format!("indexed/{name}"), size),
        &size,
        |b, _| b.iter(|| black_box(memory.query(black_box(&filters)))),
      );
      group.bench_with_input(
        BenchmarkId::new(format!("scan/{name}"), size),
        &size,
        |b, _| b.iter(|| black_box(scan_query(black_box(&events), black_box(&filters)))),
      );
    }
  }

  group.finish();
}

fn make_events(size: usize) -> Vec<Arc<Event>> {
  (0..size)
    .map(|i| {
      let author = format!("author-{:04}", i % 1_000);
      let topic = format!("topic-{:02}", i % 50);
      let mut tags = vec![
        vec!["t".into(), topic],
        vec!["p".into(), format!("author-{:04}", (i + 1) % 1_000)],
      ];
      if i.is_multiple_of(2) {
        tags.push(vec!["t".into(), "even".into()]);
      }
      Arc::new(Event {
        id: format!("{i:064x}"),
        pubkey: author,
        created_at: i as u64,
        kind: [1, 1, 1, 7][i % 4],
        tags,
        content: format!("benchmark event {i}"),
        sig: String::new(),
      })
    })
    .collect()
}

fn scan_query(events: &[Arc<Event>], filters: &[Filter]) -> Vec<Arc<Event>> {
  let mut matched = HashMap::new();
  for filter in filters {
    for event in events
      .iter()
      .rev()
      .filter(|event| filter.matches(event))
      .take(filter.limit.unwrap_or(usize::MAX))
    {
      matched
        .entry(event.id.clone())
        .or_insert_with(|| event.clone());
    }
  }

  let mut results: Vec<Arc<Event>> = matched.into_values().collect();
  results.sort_unstable_by(|a, b| {
    b.created_at
      .cmp(&a.created_at)
      .then_with(|| a.id.cmp(&b.id))
  });
  results
}

criterion_group!(benches, event_memory);
criterion_main!(benches);
