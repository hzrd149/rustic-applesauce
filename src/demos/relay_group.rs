use super::discovery::DiscoveryFactory;
use super::relay_common::{
  driver_status, log_text, origin, print_group_request, relay_host, stamp,
};
use futures_util::{Stream, StreamExt};
use rand::seq::SliceRandom;
use rustic_applesauce::relay::{PoolConfig, RelayGroup, RelayIdentity, RelayPool, RequestEvent};
use rustic_applesauce::signers::verify_event;
use rustic_applesauce::{Event, Filter};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// The default NIP-66 monitor queried for relay discovery events.
const DEFAULT_MONITOR: &str = "wss://relay.nostr.watch";
/// Kind 30166: NIP-66 relay discovery.
const RELAY_DISCOVERY_KIND: u64 = 30166;
const DISCOVERY_LIMIT: usize = 500;
type DiscoveryPool = RelayPool<DiscoveryFactory>;

pub async fn run(monitor: Option<String>, count: usize, config: PoolConfig) {
  let factory = DiscoveryFactory::new(monitor.as_deref());
  let monitor = monitor.as_deref().unwrap_or(DEFAULT_MONITOR);
  println!("=== one request across {count} random NIP-66 relays ===");
  println!("[demo] group requests complete on the first EOSE plus a 5 second grace");

  // One pool serves both stages; its single driver must be spawned before any
  // relay can connect, and adopts child drivers as identities are admitted.
  let (pool, driver) = match RelayPool::new(factory.clone(), config) {
    Ok(stack) => stack,
    Err(error) => {
      eprintln!("[demo] pool setup failed: {error}");
      return;
    }
  };
  let driver = tokio::spawn(driver);
  let discovered = discover_relays(&pool, monitor, &factory).await;
  request_group(&pool, choose(discovered, count)).await;
  pool.shutdown();
  println!("[driver] {}", driver_status(driver).await);
}

async fn request_group(pool: &DiscoveryPool, chosen: Vec<RelayIdentity>) {
  if chosen.is_empty() {
    println!("[discovery] no usable relays");
    return;
  }
  println!("[discovery] requesting from {} relays:", chosen.len());
  for relay in &chosen {
    println!("[discovery]   {}", relay_host(relay));
  }

  let group = match RelayGroup::new(pool.clone(), chosen.clone()) {
    Ok(group) => group,
    Err(error) => {
      eprintln!("[demo] group setup failed: {}", log_text(error.to_string()));
      return;
    }
  };
  let config = group.config();
  println!(
    "[demo] eose grace {:?}, hard timeout {:?}",
    config.request_eose_grace(),
    config.request_timeout()
  );

  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(10),
    ..Filter::default()
  };
  let request = group.request(vec![filter]).activate();
  let started = Instant::now();
  let summary = print_group_request(request, started).await;

  println!("[summary] completed at {}", stamp(summary.completed));
  match summary.first_eose {
    // Every member settling exhausts the merged source, which ends the request
    // before the grace interval it started can elapse.
    Some(first) if summary.eosed.len() == chosen.len() => println!(
      "[summary] first EOSE at {}, then every relay settled {} later, ending the source early",
      stamp(first),
      stamp(summary.completed.saturating_sub(first))
    ),
    Some(first) => println!(
      "[summary] first EOSE at {}, request ended {} later with some relays still missing EOSE",
      stamp(first),
      stamp(summary.completed.saturating_sub(first))
    ),
    None => println!("[summary] no relay reached EOSE"),
  }
  println!(
    "[summary] {} deduplicated events, {}/{} relays settled",
    summary.events,
    summary.eosed.len(),
    chosen.len()
  );
  for relay in &chosen {
    let events = summary.per_relay.get(relay).copied().unwrap_or(0);
    let settled = if summary.eosed.contains(relay) {
      "eose"
    } else {
      "unsettled"
    };
    println!(
      "[summary]   {} {events} first-seen, {settled}",
      relay_host(relay)
    );
  }
}

/// Drains one finite request for NIP-66 discovery events from a single monitor.
async fn discover_relays(
  pool: &DiscoveryPool,
  monitor: &str,
  factory: &DiscoveryFactory,
) -> BTreeSet<RelayIdentity> {
  println!(
    "[discovery] querying {} for kind {RELAY_DISCOVERY_KIND} events",
    origin(monitor)
  );
  let monitor_relay = match pool.relay(monitor) {
    Ok(relay) => relay,
    Err(error) => {
      eprintln!(
        "[discovery] monitor lookup failed: {}",
        log_text(error.to_string())
      );
      return BTreeSet::new();
    }
  };
  let filter = Filter {
    kinds: Some(vec![RELAY_DISCOVERY_KIND]),
    limit: Some(DISCOVERY_LIMIT),
    ..Filter::default()
  };
  let events = monitor_relay
    .request_with_timeout(vec![filter], Duration::from_secs(10))
    .activate();
  collect_discovery(events, factory).await
}

async fn collect_discovery<E: std::fmt::Debug>(
  mut events: impl Stream<Item = Result<RequestEvent, E>> + Unpin,
  factory: &DiscoveryFactory,
) -> BTreeSet<RelayIdentity> {
  let mut seen = 0usize;
  let mut relays = BTreeSet::new();
  while seen < DISCOVERY_LIMIT
    && let Some(item) = events.next().await
  {
    match item {
      Ok(RequestEvent::Event(event)) => {
        seen += 1;
        if event.kind == RELAY_DISCOVERY_KIND
          && verify_event(&event)
          && let Some(url) = discovery_url(&event)
          && let Some(identity) = factory.candidate(url)
        {
          relays.insert(identity);
        }
      }
      Ok(RequestEvent::Eose) => break,
      Ok(RequestEvent::Closed { message }) => {
        println!("[discovery] CLOSED: {}", log_text(message));
        break;
      }
      Err(error) => {
        println!("[discovery] error: {}", log_text(format!("{error:?}")));
        break;
      }
    }
  }
  println!(
    "[discovery] {seen} discovery events yielded {} usable relays",
    relays.len()
  );
  relays
}

/// Reads the `d` tag of an addressable event, which NIP-66 defines as the
/// normalized relay URL.
fn discovery_url(event: &Event) -> Option<&str> {
  event
    .tags
    .iter()
    .find(|tag| tag.first().is_some_and(|name| name == "d"))
    .and_then(|tag| tag.get(1))
    .map(String::as_str)
}

/// Shuffles the discovered set and keeps at most `count` relays.
fn choose(relays: BTreeSet<RelayIdentity>, count: usize) -> Vec<RelayIdentity> {
  let mut relays: Vec<_> = relays.into_iter().collect();
  relays.shuffle(&mut rand::thread_rng());
  relays.truncate(count);
  relays
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::{FutureExt, stream};

  #[tokio::test(start_paused = true)]
  async fn an_uncooperative_monitor_cannot_exceed_the_local_cap_or_withhold_eose() {
    let response =
      (0..501).map(|i| Ok::<_, ()>(RequestEvent::Event(crate::demos::note(&i.to_string()))));
    let mut events = stream::iter(response).chain(stream::pending());
    let factory = DiscoveryFactory::new(None);
    let relays = tokio::time::timeout(
      Duration::from_secs(1),
      collect_discovery(&mut events, &factory),
    )
    .await
    .expect("invalid events count towards the discovery limit even without EOSE");
    assert!(relays.is_empty());
    assert_eq!(
      events.next().now_or_never().flatten(),
      Some(Ok(RequestEvent::Event(crate::demos::note("500"))))
    );
  }

  #[tokio::test]
  async fn setup_errors_and_invalid_monitors_do_not_leave_a_driver_running() {
    let invalid = PoolConfig::default().with_operation_capacity(0);
    assert!(invalid.validate().is_err());
    tokio::time::timeout(Duration::from_secs(1), async {
      run(Some("invalid".into()), 1, invalid).await;
      run(Some("invalid".into()), 1, PoolConfig::default()).await;
    })
    .await
    .expect("neither case should wait for a relay");
  }

  #[test]
  fn random_selection_is_bounded_and_never_repeats_a_member() {
    let relays: BTreeSet<_> = (0..5)
      .map(|i| RelayIdentity::try_new(format!("wss://relay{i}.example")).unwrap())
      .collect();
    assert!(choose(relays.clone(), 0).is_empty());
    let chosen = choose(relays.clone(), 3);
    assert_eq!(chosen.len(), 3);
    let unique = BTreeSet::from_iter(chosen);
    assert_eq!(unique.len(), 3);
    assert!(unique.is_subset(&relays));
    assert_eq!(BTreeSet::from_iter(choose(relays.clone(), 10)), relays);
  }
}
