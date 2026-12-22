use super::relay_common::{driver_status, log_text, origin, short_id, stamp};
use futures_util::{Stream, StreamExt};
use rustic_applesauce::Filter;
use rustic_applesauce::relay::{Nip01Codec, Relay, RelayOperationError, SubscriptionEvent};
use rustic_applesauce::streams::BoxStream;
use rustic_applesauce::transport::{
  BackoffState, ConnectionConfig, ConnectionState, ManagedSocketEvent, managed_socket,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub async fn run(url: Option<String>, seconds: Option<u64>) {
  let url = url.as_deref().unwrap_or("wss://nos.lol");
  println!("=== live reconnecting subscription: {} ===", origin(url));
  println!("[demo] one REQ per transport session; a lost session re-subscribes after backoff");

  let (socket, driver) = match managed_socket(url, ConnectionConfig::default()) {
    Ok(stack) => stack,
    Err(error) => {
      eprintln!(
        "[demo] WebSocket setup failed: {}",
        log_text(error.to_string())
      );
      return;
    }
  };
  let driver = tokio::spawn(driver);
  let started = Instant::now();

  // Lifecycle is watched, not driven: `state` creates no connection demand, so
  // the reconnect it reports is the one the subscription itself asked for.
  let states = tokio::spawn(report_states(socket.state(), started));
  let cooldowns = tokio::spawn(report_backoff(socket.backoff_state(), started));

  let relay = Relay::new(Nip01Codec::new(socket));
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(3),
    ..Filter::default()
  };

  let sessions = Arc::new(AtomicUsize::new(0));

  // `retry` re-activates the inert subscription factory, which allocates a new
  // subscription id and sends a fresh REQ. The re-sent REQ waits for the
  // transport to reopen, so the connection layer's backoff paces the retries.
  let subscription = relay
    .subscribe(vec![filter])
    .tap(
      {
        let sessions = Arc::clone(&sessions);
        move |item| {
          if let Err(error) = item
            && is_session_loss(error)
          {
            let session = sessions.fetch_add(1, Ordering::Relaxed) + 1;
            println!(
              "[sub {}] session {session} ended: {}",
              stamp(started.elapsed()),
              log_text(error.to_string())
            );
          }
        }
      },
      || {},
      || {},
    )
    .retry(usize::MAX, is_session_loss);

  // Returning from the consumer drops the live operation before shutdown,
  // releasing demand and allowing the subscription to send its CLOSE.
  let events = print_subscription(
    subscription.activate(),
    started,
    seconds,
    tokio::signal::ctrl_c(),
  )
  .await;
  println!(
    "[demo] {events} events across {} session(s)",
    sessions.load(Ordering::Relaxed) + 1
  );

  relay.shutdown();
  let _ = states.await;
  cooldowns.abort();
  println!("[driver] {}", driver_status(driver).await);
}

async fn print_subscription(
  live: impl Stream<Item = Result<SubscriptionEvent, RelayOperationError<ManagedSocketEvent>>>,
  started: Instant,
  seconds: Option<u64>,
  interrupted: impl Future,
) -> usize {
  tokio::pin!(live);
  let mut events = 0;
  let consume = async {
    while let Some(item) = live.next().await {
      let at = stamp(started.elapsed());
      match item {
        Ok(SubscriptionEvent::Event(event)) => {
          events += 1;
          println!(
            "[sub {at}] event kind={} id={} content=\"{}\"",
            event.kind,
            short_id(&event.id),
            log_text(event.snippet(64))
          );
        }
        Ok(SubscriptionEvent::Eose) => {
          println!("[sub {at}] EOSE — stored events done, live from here")
        }
        Ok(SubscriptionEvent::Closed { message }) => {
          println!("[sub {at}] CLOSED: {}", log_text(message))
        }
        Err(error) => println!("[sub {at}] unrecoverable: {}", log_text(error.to_string())),
      }
    }
  };

  tokio::select! {
    () = consume => println!("[demo] subscription ended on its own"),
    _ = interrupted => println!("[demo] interrupted"),
    () = deadline(seconds) => println!("[demo] ran for the requested {} seconds", seconds.unwrap_or(0)),
  }

  events
}

/// Classifies the failures that end one transport session but leave the
/// subscription worth re-establishing on the next one.
///
/// Lag is deliberately excluded: dropped values are correctness-relevant and
/// must surface rather than be papered over by a silent re-subscribe.
fn is_session_loss(error: &RelayOperationError<ManagedSocketEvent>) -> bool {
  matches!(
    error,
    RelayOperationError::Transport(_) | RelayOperationError::ReplyViewExhausted
  )
}

/// Prints the socket-construction cooldown that paces reconnect attempts.
///
/// The lifecycle stream reports `Dormant` across a cooldown, so without this
/// the wait before the next attempt would be visible only as a gap in the log.
async fn report_backoff(mut cooldowns: BoxStream<BackoffState>, started: Instant) {
  while let Some(state) = cooldowns.next().await {
    if let BackoffState::CoolingDown {
      failed_attempts,
      retry_at,
      cause,
    } = state
    {
      println!(
        "[conn {}] cooling down {:?} after {failed_attempts} failed attempt(s): {}",
        stamp(started.elapsed()),
        retry_at.saturating_duration_since(tokio::time::Instant::now()),
        log_text(cause.to_string())
      );
    }
  }
}

/// Prints every connection lifecycle transition until the driver stops.
async fn report_states(mut states: BoxStream<ConnectionState>, started: Instant) {
  while let Some(state) = states.next().await {
    let at = stamp(started.elapsed());
    match state {
      ConnectionState::Dormant => println!("[conn {at}] dormant"),
      ConnectionState::Connecting { attempt } => {
        println!("[conn {at}] connecting (attempt {attempt})")
      }
      ConnectionState::Open => println!("[conn {at}] open"),
      ConnectionState::KeepingAlive { .. } => println!("[conn {at}] keeping alive"),
      ConnectionState::BackingOff {
        attempt,
        retry_at,
        error,
      } => println!(
        "[conn {at}] backing off {:?} after attempt {attempt}: {}",
        retry_at.saturating_duration_since(tokio::time::Instant::now()),
        log_text(error.to_string())
      ),
      ConnectionState::ShuttingDown => println!("[conn {at}] shutting down"),
      ConnectionState::Stopped => {
        println!("[conn {at}] stopped");
        return;
      }
    }
  }
}

/// Waits for the optional run duration, or forever when none was requested.
async fn deadline(seconds: Option<u64>) {
  match seconds {
    Some(seconds) => tokio::time::sleep(Duration::from_secs(seconds)).await,
    None => std::future::pending().await,
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::stream;
  use rustic_applesauce::transport::ConnectionError;
  use tokio::sync::{mpsc, oneshot};
  use tokio_stream::wrappers::ReceiverStream;

  #[tokio::test]
  async fn only_events_count_toward_the_live_subscription_summary() {
    let (tx, rx) = mpsc::channel(4);
    let (_stop, interrupted) = oneshot::channel::<()>();
    for event in [
      SubscriptionEvent::Event(crate::demos::note("stored")),
      SubscriptionEvent::Eose,
      SubscriptionEvent::Event(crate::demos::note("live")),
      SubscriptionEvent::Closed {
        message: "done".into(),
      },
    ] {
      tx.send(Ok(event)).await.unwrap();
    }
    drop(tx);
    let events =
      print_subscription(ReceiverStream::new(rx), Instant::now(), None, interrupted).await;
    assert_eq!(events, 2);
  }

  #[tokio::test]
  async fn an_interrupt_releases_the_live_view_even_without_a_deadline() {
    let (tx, rx) = mpsc::channel(1);
    let (stop, interrupted) = oneshot::channel();
    stop.send(()).unwrap();
    let events =
      print_subscription(ReceiverStream::new(rx), Instant::now(), None, interrupted).await;
    assert_eq!(events, 0);
    assert!(tx.is_closed());
  }

  #[tokio::test(start_paused = true)]
  async fn silent_stream_is_cancelled_at_its_deadline() {
    let (tx, rx) = mpsc::channel(1);
    let (_stop, interrupted) = oneshot::channel::<()>();
    let start = tokio::time::Instant::now();
    let events = print_subscription(
      ReceiverStream::new(rx),
      Instant::now(),
      Some(5),
      interrupted,
    )
    .await;
    assert_eq!(events, 0);
    assert!(tx.is_closed());
    assert_eq!(start.elapsed(), Duration::from_secs(5));
  }

  #[tokio::test]
  async fn lag_ends_the_subscription_without_triggering_a_retry() {
    let lag = RelayOperationError::Lagged { missed: 1 };
    assert!(!is_session_loss(&lag));
    assert!(is_session_loss(&RelayOperationError::ReplyViewExhausted));
    let (tx, rx) = mpsc::channel(1);
    let (_stop, interrupted) = oneshot::channel::<()>();
    tx.send(Err(lag)).await.unwrap();
    drop(tx);
    let events =
      print_subscription(ReceiverStream::new(rx), Instant::now(), None, interrupted).await;
    assert_eq!(events, 0);
  }

  #[tokio::test]
  async fn reporters_handle_short_lived_states_and_end_on_shutdown() {
    let started = Instant::now();
    let retry_at = tokio::time::Instant::now() + Duration::from_secs(1);
    let error = Arc::new(ConnectionError::ConnectTimeout);
    let cooldowns = stream::iter([
      BackoffState::Ready,
      BackoffState::CoolingDown {
        failed_attempts: 1,
        retry_at,
        cause: error.clone(),
      },
    ]);
    report_backoff(Box::pin(cooldowns), started).await;

    // A real watch channel may coalesce back-to-back lifecycle updates.
    let states = stream::iter([
      ConnectionState::Dormant,
      ConnectionState::Connecting { attempt: 1 },
      ConnectionState::BackingOff {
        attempt: 1,
        retry_at,
        error,
      },
      ConnectionState::Open,
      ConnectionState::KeepingAlive { until: retry_at },
      ConnectionState::ShuttingDown,
      ConnectionState::Stopped,
    ])
    .chain(stream::pending());
    tokio::time::timeout(
      Duration::from_secs(1),
      report_states(Box::pin(states), started),
    )
    .await
    .expect("stopped is terminal even before the sender drops");
  }
}
