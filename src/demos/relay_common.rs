use futures_util::StreamExt;
use regex::Regex;
use rustic_applesauce::relay::{RelayIdentity, RelayTagged, RequestEvent};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Display};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

/// Aggregate observations collected while draining one finite group request.
#[derive(Debug, Default)]
pub struct GroupRequestSummary {
  /// Elapsed time at the first EOSE from any member, if one arrived.
  pub first_eose: Option<Duration>,
  /// Elapsed time at which the group operation completed on its own.
  pub completed: Duration,
  /// Deduplicated events credited to the relay that delivered each one first.
  pub per_relay: BTreeMap<RelayIdentity, usize>,
  /// Members that reported EOSE before the group request completed.
  pub eosed: BTreeSet<RelayIdentity>,
  /// Total events observed after cross-relay deduplication.
  pub events: usize,
}

/// Prints every provenance-tagged value of a group request until it completes.
///
/// This never breaks on EOSE. A group request keeps yielding for its EOSE
/// grace interval after the first member settles, and terminating early would
/// hide exactly the behavior worth demonstrating.
pub async fn print_group_request<S, T, E>(events: S, started: Instant) -> GroupRequestSummary
where
  S: futures_util::Stream<Item = Result<RelayTagged<RequestEvent, T>, E>>,
  T: Debug,
  E: Debug,
{
  let mut events = Box::pin(events);
  let mut summary = GroupRequestSummary::default();
  while let Some(item) = events.next().await {
    let at = stamp(started.elapsed());
    match item {
      Ok(RelayTagged { relay, outcome }) => {
        let host = relay_host(&relay);
        match outcome {
          Ok(RequestEvent::Event(event)) => {
            summary.events += 1;
            *summary.per_relay.entry(relay.clone()).or_default() += 1;
            println!(
              "[req {at}] {host} event kind={} id={} content=\"{}\"",
              event.kind,
              short_id(&event.id),
              log_text(event.snippet(48))
            );
          }
          Ok(RequestEvent::Eose) => {
            summary.first_eose.get_or_insert(started.elapsed());
            summary.eosed.insert(relay.clone());
            println!("[req {at}] {host} EOSE");
          }
          Ok(RequestEvent::Closed { message }) => {
            println!("[req {at}] {host} CLOSED: {}", log_text(message))
          }
          Err(error) => println!(
            "[req {at}] {host} error: {}",
            log_text(format!("{error:?}"))
          ),
        }
      }
      Err(error) => println!("[req {at}] group error: {}", log_text(format!("{error:?}"))),
    }
  }
  summary.completed = started.elapsed();
  summary
}

/// Formats an elapsed duration as a stable relative timestamp.
pub fn stamp(elapsed: Duration) -> String {
  format!("+{:.2}s", elapsed.as_secs_f64())
}

/// Returns the host portion of a relay identity for compact log lines.
pub fn relay_host(relay: &RelayIdentity) -> &str {
  let text = relay.as_str();
  let text = text
    .strip_prefix("wss://")
    .or_else(|| text.strip_prefix("ws://"))
    .unwrap_or(text);
  text.split(['/', '?']).next().unwrap_or_default()
}

pub(super) fn origin(raw: &str) -> String {
  match url::Url::parse(raw) {
    Ok(url) if matches!(url.scheme(), "ws" | "wss") => url.origin().ascii_serialization(),
    _ => "<invalid URL>".to_owned(),
  }
}

// Peer messages and transport errors can echo URLs, contain terminal escape
// sequences or be many megabytes long. Keep each diagnostic to one short line.
pub(super) fn log_text(raw: impl AsRef<str>) -> String {
  static URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:wss?|https?)://\S+").expect("fixed URL pattern"));
  let text: String = raw.as_ref().chars().take(256).collect();
  URL
    .replace_all(&text, "<redacted URL>")
    .chars()
    .flat_map(char::escape_debug)
    .collect()
}

pub fn short_id(id: &str) -> String {
  log_text(id.chars().take(12).collect::<String>())
}

pub(super) async fn driver_status<E: Display>(driver: JoinHandle<Result<(), E>>) -> String {
  match driver.await {
    Ok(Ok(())) => "stopped cleanly".into(),
    Ok(Err(error)) => log_text(error.to_string()),
    Err(error) => format!("task failed: {}", log_text(error.to_string())),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::stream;
  use rustic_applesauce::relay::GroupOperationError;

  #[test]
  fn logs_omit_endpoint_secrets_bound_peer_text_and_escape_control_characters() {
    let relay =
      RelayIdentity::try_new("wss://relay.example:8443/path-secret?token=secret").unwrap();
    assert_eq!(relay_host(&relay), "relay.example:8443");
    assert_eq!(
      origin("ws://user:pass@[::1]:8090/s?auth=secret"),
      "ws://[::1]:8090"
    );
    assert_eq!(origin("invalid?auth=secret"), "<invalid URL>");
    assert_eq!(origin("file:///private/secret"), "<invalid URL>");
    assert_eq!(
      log_text("denied wss://user:pass@relay.example/path?t=se'cret"),
      "denied <redacted URL>"
    );
    assert_eq!(log_text("a".repeat(500)), "a".repeat(256));
    assert_eq!(short_id("💡".repeat(20).as_str()), "💡".repeat(12));
    assert_eq!(short_id("\n\u{1b}[2J\r"), r"\n\u{1b}[2J\r");
    assert_eq!(log_text("\u{202e}\u{2028}"), r"\u{202e}\u{2028}");
  }

  #[tokio::test]
  async fn failing_members_and_group_timeout_are_not_counted_as_eose() {
    let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
    let other = RelayIdentity::try_new("wss://other.example").unwrap();
    let event = crate::demos::note("0123456789abcdef");
    let values = stream::iter([
      Ok(RelayTagged {
        relay: relay.clone(),
        outcome: Ok(RequestEvent::Event(event)),
      }),
      Ok(RelayTagged {
        relay: relay.clone(),
        outcome: Ok(RequestEvent::Eose),
      }),
      Ok(RelayTagged {
        relay: other.clone(),
        outcome: Ok(RequestEvent::Closed {
          message: "denied".into(),
        }),
      }),
      Ok(RelayTagged {
        relay: RelayIdentity::try_new("ws://offline.example").unwrap(),
        outcome: Err("disconnected"),
      }),
      Err(GroupOperationError::<()>::Timeout {
        duration: Duration::from_secs(5),
      }),
    ]);
    let summary = print_group_request(values, Instant::now()).await;
    assert!(summary.first_eose.unwrap() <= summary.completed);
    assert_eq!(summary.eosed, BTreeSet::from([relay.clone()]));
    assert_eq!(summary.events, 1);
    assert_eq!(summary.per_relay[&relay], 1);
    assert!(!summary.per_relay.contains_key(&other));
    assert_eq!(relay_host(&relay), "relay.example");
  }

  #[tokio::test]
  async fn driver_failure_is_distinct_from_a_cancelled_task() {
    let stopped = tokio::spawn(async { Ok::<(), String>(()) });
    assert_eq!(driver_status(stopped).await, "stopped cleanly");
    let failed = tokio::spawn(async { Err("socket closed".to_string()) });
    assert_eq!(driver_status(failed).await, "socket closed");
    let cancelled = tokio::spawn(std::future::pending::<Result<(), String>>());
    cancelled.abort();
    assert!(driver_status(cancelled).await.starts_with("task failed:"));
  }
}
