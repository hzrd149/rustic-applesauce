use std::collections::VecDeque;
use std::future::pending;

use super::*;
use crate::relay::RelayAuthContext;
use crate::relay::support::test_socket::{FakeSocket, Signal};
use crate::rx::{DeliveryError, Observer, Subject};
use crate::streams::Capacity;

type Failure = RelayClientError<Signal>;
type Script = OperationSpec<u8, Failure, ()>;

fn scripts(attempts: Vec<Vec<Result<u8, Failure>>>) -> Script {
  let attempts = Mutex::new(VecDeque::from(attempts));
  OperationSpec::new(move || {
    let next = attempts.lock().pop_front().unwrap();
    Ok(((), Box::pin(futures_util::stream::iter(next))))
  })
}

fn request() -> ClientMessage {
  ClientMessage::Count {
    id: "counter-1".into(),
    filters: vec![],
  }
}

fn reject() -> Result<u8, Failure> {
  Err(Failure::AuthRequired("auth-required: a challenge".into()))
}

fn ready() -> AuthRetryConfig<Failure> {
  AuthRetryConfig {
    auth: RelayAuthOptions {
      wait_for_auth: AuthRequirement::Pubkeys(Vec::new()),
      ..Default::default()
    },
    ..Default::default()
  }
}

#[tokio::test]
async fn retry_budget_resets_only_after_a_real_response_and_never_retries_terminal_errors() {
  let (_, relay) = FakeSocket::new();
  let first = scripts(vec![
    vec![Ok(0), reject()],
    vec![Ok(1), reject()],
    vec![Ok(0), reject()],
  ]);
  let mut retry = auth_retry(first, &relay, request(), ready(), |n| *n != 0).activate();
  for expected in [0, 1, 0] {
    assert_eq!(retry.next().await.unwrap().unwrap(), expected);
  }
  let failure = retry.next().await.unwrap().unwrap_err();
  assert!(matches!(
    failure,
    AuthRetryError::Terminal(Failure::AuthRequired(_))
  ));
  assert!(failure.auth_required_reason().is_none());
  assert!(retry.next().await.is_none());
  let source = scripts(vec![vec![reject()]]);
  let mut config = ready();
  config.auth.auth_retries = 0;
  let once = auth_retry(source, &relay, request(), config, |_| true);
  let twice = auth_retry(once, &relay, request(), ready(), |_| true);
  assert!(matches!(
    twice.activate().next().await.unwrap().unwrap_err(),
    AuthRetryError::Source(AuthRetryError::Terminal(_))
  ));
  let plain = AuthRetryError::Source(reject().unwrap_err());
  assert_eq!(
    plain.auth_required_reason(),
    Some("auth-required: a challenge")
  );
  let converted: AuthRetryError<Failure> = Failure::Cancelled.into();
  assert!(matches!(converted.into_error(), Failure::Cancelled));
}

#[tokio::test]
async fn concurrent_refusals_join_one_handler_and_stale_refusals_resend_without_spending() {
  let (_, relay) = FakeSocket::new();
  let gate = AuthPhaseGate::new();
  let phases = SharedAuthPhases::default();
  let contexts = Arc::new(Mutex::new(Vec::new()));
  let resume = CancellationToken::new();
  let make = |counter: Arc<AtomicUsize>| {
    let contexts = contexts.clone();
    let resume = resume.clone();
    let mut config = ready();
    config.phases = Some(phases.clone());
    config.counter = Some(counter);
    config.auth.gate = Some(gate.clone());
    config.auth.on_auth_required = Some(Arc::new(move |context: RelayAuthContext| {
      contexts.lock().push(context);
      let resume = resume.clone();
      Box::pin(async move {
        resume.cancelled().await;
        Ok(())
      })
    }));
    let source = scripts(vec![vec![Ok(0), reject()], vec![Ok(1)]]);
    auth_retry(source, &relay, request(), config, |n| *n == 1).activate()
  };
  let a = Arc::new(AtomicUsize::new(0));
  let b = Arc::new(AtomicUsize::new(0));
  let mut first = make(a.clone());
  let mut joined = make(b.clone());
  let mut late = make(b.clone());
  for operation in [&mut first, &mut joined, &mut late] {
    assert_eq!(operation.next().await.unwrap().unwrap(), 0);
  }
  assert!(first.next().now_or_never().is_none());
  assert!(joined.next().now_or_never().is_none());
  assert!(gate.active() && phases.active());
  assert_eq!(a.load(Ordering::Acquire), 1);
  assert_eq!(b.load(Ordering::Acquire), 0);
  assert_eq!(contexts.lock().len(), 1);
  let call = contexts.lock()[0].clone();
  assert_eq!(call.reason, "auth-required: a challenge");
  assert!(matches!(call.request, ClientMessage::Count { .. }));
  assert!(!call.signal.is_cancelled());
  resume.cancel();
  assert_eq!(first.next().await.unwrap().unwrap(), 1);
  assert!(!gate.active() && !phases.active());
  assert_eq!(phases.epoch(), 1);
  assert!(call.signal.is_cancelled());
  assert_eq!(joined.next().await.unwrap().unwrap(), 1);
  assert_eq!(late.next().await.unwrap().unwrap(), 1);
  assert_eq!(contexts.lock().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn handler_failure_timeout_and_drop_release_the_phase_and_cancel_the_signal() {
  let (_, relay) = FakeSocket::new();
  for mode in 0..3 {
    let mut config = ready();
    let gate = AuthPhaseGate::new();
    let phases = SharedAuthPhases::default();
    let signals = Arc::new(Mutex::new(Vec::new()));
    let recorded = signals.clone();
    config.phases = Some(phases.clone());
    config.auth.gate = Some(gate.clone());
    config.auth.auth_timeout = (mode != 0).then_some(Duration::from_secs(3));
    config.auth.on_auth_required = Some(Arc::new(move |context| {
      recorded.lock().push(context.signal);
      Box::pin(async move {
        if mode == 2 {
          Err("signing denied".into())
        } else {
          pending().await
        }
      })
    }));
    let mut op = auth_retry(
      scripts(vec![vec![reject()]]),
      &relay,
      request(),
      config,
      |_| true,
    )
    .activate();
    if mode == 0 {
      assert!(op.next().now_or_never().is_none());
      tokio::time::advance(Duration::from_secs(60)).await;
      assert!(op.next().now_or_never().is_none());
      assert!(phases.active() && gate.active());
      drop(op);
    } else {
      let error = op.next().await.unwrap().unwrap_err().into_error();
      if mode == 1 {
        assert!(matches!(error, Failure::AuthTimeout(_)));
      } else {
        assert!(matches!(error,Failure::AuthHandler{cause,..}if cause=="signing denied"));
      }
    }
    assert!(signals.lock()[0].is_cancelled());
    assert!(!phases.active() && !gate.active());
    assert_eq!(phases.epoch(), 0);
  }
}

fn is_progress(value: &u8) -> bool {
  *value != 0
}

#[tokio::test(start_paused = true)]
async fn gate_pauses_remaining_timeout_and_rejected_bookkeeping_keeps_timer_armed() {
  let gate = AuthPhaseGate::new();
  let mut subject = Subject::<u8>::shared();
  let source = suspendable_timeout(
    subject.clone().into_cloneable_boxed(),
    Duration::from_secs(5),
    gate.clone(),
    is_progress,
    None,
  );
  let mut values = rx::try_bounded(source, Capacity::new(4).unwrap());
  assert!(values.next().now_or_never().is_none());
  tokio::task::yield_now().await;
  tokio::time::advance(Duration::from_secs(2)).await;
  let guard = gate.enter();
  let _ = subject.on_next(0);
  assert_eq!(values.next().await.unwrap().unwrap(), 0);
  tokio::time::advance(Duration::from_secs(60)).await;
  assert!(values.next().now_or_never().is_none());
  drop(guard);
  tokio::time::advance(Duration::from_secs(2)).await;
  assert!(values.next().now_or_never().is_none());
  assert!(matches!(
    values.next().await.unwrap(),
    Err(DeliveryError::Source(TimeoutError::Elapsed(_)))
  ));
}

#[tokio::test(start_paused = true)]
async fn timeout_fallback_disarming_and_absolute_lifetime_follow_rx_termination() {
  let gate = AuthPhaseGate::new();
  let budget = Duration::from_secs(3);
  let fallback = suspendable_timeout(
    rx::never(),
    budget,
    gate.clone(),
    is_progress,
    Some(rx::of(7)),
  );
  assert_eq!(rx::first_value_from(fallback).await, Ok(7));
  let disabled = suspendable_timeout(rx::of(42), Duration::ZERO, gate.clone(), is_progress, None);
  assert_eq!(rx::first_value_from(disabled).await, Ok(42));
  let failed = suspendable_timeout(
    rx::throw_error::<u8, _>("broken"),
    budget,
    gate.clone(),
    |_| true,
    None,
  );
  assert_eq!(
    rx::first_value_from(failed).await,
    Err(rx::ValueError::Source(TimeoutError::Source("broken")))
  );
  let mut subject = Subject::<u8>::shared();
  let source = subject.clone().into_cloneable_boxed();
  let once = suspendable_timeout(source.clone(), budget, gate.clone(), is_progress, None);
  let lifetime = auth_suspendable_lifetime(source, budget, gate);
  let mut first = rx::try_bounded(once, Capacity::new(4).unwrap());
  let mut absolute = rx::try_bounded(lifetime, Capacity::new(4).unwrap());
  assert!(first.next().now_or_never().is_none() && absolute.next().now_or_never().is_none());
  let _ = subject.on_next(8);
  assert_eq!(first.next().await.unwrap().unwrap(), 8);
  assert_eq!(absolute.next().await.unwrap().unwrap(), 8);
  assert!(matches!(
    absolute.next().await.unwrap(),
    Err(DeliveryError::Source(TimeoutError::Elapsed(_)))
  ));
  assert!(first.next().now_or_never().is_none());
  let _ = subject.on_next(9);
  assert_eq!(first.next().await.unwrap().unwrap(), 9);
}

fn custom_hooks(
  ready: Rx<bool, Failure>,
  logs: Arc<Mutex<Vec<String>>>,
  keys: Vec<String>,
) -> AuthRetryHooks<Failure> {
  AuthRetryHooks {
    build_context: Arc::new(|reason, signal| RelayAuthContext {
      relay: None,
      url: "wss://hooks.example/".to_owned(),
      challenge: None,
      request: request(),
      requirement: AuthRequirement::Any,
      missing_pubkeys: None,
      reason,
      signal,
    }),
    auth_satisfied: Arc::new(move |_| ready.clone()),
    satisfied_pubkeys: Arc::new(move || keys.clone()),
    errors: AuthRetryErrors {
      exhausted: Arc::new(Failure::AuthRequired),
      handler: Arc::new(|reason, cause| Failure::AuthHandler { reason, cause }),
      timeout: Arc::new(Failure::AuthTimeout),
    },
    log: Some(Arc::new(move |line| logs.lock().push(line.to_owned()))),
  }
}

fn classify(error: &Failure) -> Option<String> {
  error.auth_required_reason().map(str::to_owned)
}

fn observable_rules() -> ObservableAuthRetryConfig<u8, Failure> {
  ObservableAuthRetryConfig {
    retry: AuthRetryConfig::default(),
    hooks: custom_hooks(
      rx::of(true).with_error_type().into_cloneable_boxed(),
      Arc::default(),
      vec![],
    ),
    is_progress: Arc::new(is_progress),
    auth_required_reason: Arc::new(classify),
  }
}

#[tokio::test]
async fn observable_auth_retry_preserves_inline_values_and_resets_only_on_progress() {
  let mut subject = Subject::<u8, Failure>::shared();
  let values = Arc::new(Mutex::new(Vec::new()));
  let received = values.clone();
  let output = auth_retry_observable(subject.clone().into_cloneable_boxed(), observable_rules());
  let sub = output.subscribe_with_callback(
    move |value| received.lock().push(value),
    |_| panic!("still subscribed"),
  );
  let _ = subject.on_next(7);
  assert_eq!(*values.lock(), [7]);
  drop(sub);
  let _ = subject.on_next(8);
  assert_eq!(*values.lock(), [7]);

  for progress in [0, 1] {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();
    let source = rx::defer(move || {
      let refusal = || rx::throw_error::<u8, _>(Failure::AuthRequired("required".into()));
      match counter.fetch_add(1, Ordering::SeqCst) {
        0 => refusal(),
        1 => rx::of(progress)
          .with_error_type()
          .concat(refusal())
          .into_cloneable_boxed(),
        _ => rx::throw_error(Failure::Cancelled),
      }
    });
    let mut stream = rx::try_bounded(
      auth_retry_observable(source, observable_rules()),
      Capacity::new(4).unwrap(),
    );
    assert_eq!(stream.next().await.unwrap().unwrap(), progress);
    let failure = stream.next().await.unwrap().unwrap_err();
    if progress == 0 {
      assert!(matches!(
        failure,
        DeliveryError::Source(AuthRetryError::Terminal(Failure::AuthRequired(_)))
      ));
      assert_eq!(attempts.load(Ordering::Acquire), 2);
    } else {
      assert!(matches!(
        failure,
        DeliveryError::Source(AuthRetryError::Source(Failure::Cancelled))
      ));
      assert_eq!(attempts.load(Ordering::Acquire), 3);
    }
    assert!(stream.next().await.is_none());
  }
}

#[tokio::test]
async fn standalone_auth_retry_builds_context_waits_for_status_and_logs_the_request_id() {
  let logs = Arc::new(Mutex::new(Vec::new()));
  let mut config = ready();
  let active = AuthPhaseGate::new();
  config.auth.gate = Some(active.clone());
  config.auth.wait_for_auth = AuthRequirement::Pubkeys(vec!["alice".to_owned(), "bob".to_owned()]);
  config.auth.auth_timeout = None;
  let signal = Arc::new(Mutex::new(None));
  let held = signal.clone();
  config.auth.on_auth_required = Some(Arc::new(move |context| {
    assert_eq!(context.url, "wss://hooks.example/");
    *held.lock() = Some(context.signal);
    Box::pin(async { Ok(()) })
  }));
  let mut subject = Subject::<bool, Failure>::shared();
  let hooks = custom_hooks(
    subject.clone().into_cloneable_boxed(),
    logs.clone(),
    vec!["alice".into(), "bob".into()],
  );
  let mut op = auth_retry_with(
    scripts(vec![vec![reject()], vec![Ok(7)]]),
    config,
    hooks,
    |_| true,
    classify,
  )
  .activate();
  assert!(op.next().now_or_never().is_none());
  assert!(active.active());
  assert!(!signal.lock().as_ref().unwrap().is_cancelled());
  let _ = subject.on_next(false);
  assert!(op.next().now_or_never().is_none());
  let _ = subject.on_next(true);
  assert_eq!(op.next().await.unwrap().unwrap(), 7);
  assert!(!active.active());
  assert!(signal.lock().as_ref().unwrap().is_cancelled());
  assert!(op.next().await.is_none());
  let messages = logs.lock();
  assert_eq!(messages.len(), 4);
  assert!(
    messages
      .iter()
      .all(|msg| msg.starts_with("COUNT counter- (no filters) — "))
  );
  assert!(messages[0].ends_with("entering phase 1/1"));
  assert!(messages[1].contains("invoking"));
  assert!(messages[2].ends_with("waiting for alice,bob"));
  assert!(messages[3].ends_with("satisfied by alice,bob"));
}

#[tokio::test(start_paused = true)]
async fn standalone_retry_maps_handler_panics_timeouts_errors_and_empty_status() {
  for mode in 0..10 {
    let logs = Arc::new(Mutex::new(Vec::new()));
    let mut config = AuthRetryConfig::default();
    let status = match mode {
      0 => rx::empty::<bool>().with_error_type().into_cloneable_boxed(),
      1 => rx::throw_error(Failure::Cancelled),
      2 => rx::never::<bool>().with_error_type().into_cloneable_boxed(),
      _ => rx::of(true).with_error_type().into_cloneable_boxed(),
    };
    let mut hooks = custom_hooks(status, logs.clone(), vec![]);
    match mode {
      3 => config.auth.wait_for_auth = AuthRequirement::Disabled,
      4 => config.auth.auth_retries = 0,
      5 => config.auth.on_auth_required = Some(Arc::new(|_| panic!("synchronous failure"))),
      6 => {
        config.auth.on_auth_required =
          Some(Arc::new(|_| Box::pin(async { Err("denied\n".into()) })))
      }
      7 => {
        config.auth.on_auth_required = Some(Arc::new(|_| {
          Box::pin(async { std::panic::panic_any(String::from("late panic")) })
        }))
      }
      8 => hooks.log = None,
      _ => {}
    }
    let mut op = auth_retry_with(
      scripts(vec![vec![reject()], vec![Ok(8)]]),
      config,
      hooks,
      |_| true,
      classify,
    )
    .activate();
    let result = op.next().await.unwrap().map_err(AuthRetryError::into_error);
    match mode {
      0 | 8 | 9 => assert_eq!(result.unwrap(), 8),
      1 => assert!(matches!(result, Err(Failure::Cancelled))),
      2 => assert!(matches!(result, Err(Failure::AuthTimeout(_)))),
      3 | 4 => assert!(matches!(result, Err(Failure::AuthRequired(_)))),
      _ => assert!(matches!(result, Err(Failure::AuthHandler { .. }))),
    }
    let joined = logs.lock().join("\n");
    match mode {
      2 => assert!(joined.contains("timed out after 30000ms")),
      3 => assert!(joined.contains("opted out")),
      4 => assert!(joined.contains("exhausted")),
      5 => assert!(joined.contains("threw synchronously")),
      6 => assert!(joined.contains("denied\\x0a")),
      7 => assert!(joined.contains("late panic")),
      8 => assert!(joined.is_empty()),
      9 => assert!(joined.contains("no pubkeys reported")),
      _ => {}
    }
  }
}

#[tokio::test]
async fn custom_shared_phase_logs_joined_and_stale_refusals_separately() {
  let logs = Arc::new(Mutex::new(Vec::new()));
  let mut status = Subject::<bool, Failure>::shared();
  let phases = SharedAuthPhases::default();
  let make = || {
    let hooks = custom_hooks(status.clone().into_cloneable_boxed(), logs.clone(), vec![]);
    let config = AuthRetryConfig {
      phases: Some(phases.clone()),
      ..Default::default()
    };
    auth_retry_with(
      scripts(vec![vec![Ok(0), reject()], vec![Ok(1)]]),
      config,
      hooks,
      |n| *n > 0,
      classify,
    )
    .activate()
  };
  let mut first = make();
  let mut joined = make();
  let mut stale = make();
  for slot in [&mut first, &mut joined, &mut stale] {
    assert_eq!(slot.next().await.unwrap().unwrap(), 0);
  }
  assert!(first.next().now_or_never().is_none());
  assert!(joined.next().now_or_never().is_none());
  let _ = status.on_next(true);
  for slot in [&mut first, &mut joined, &mut stale] {
    assert_eq!(slot.next().await.unwrap().unwrap(), 1);
  }
  let lines = logs.lock().join("\n");
  assert!(lines.contains("joining an auth phase"));
  assert!(lines.contains("predates"));
}

#[test]
fn auth_log_summaries_expose_counts_instead_of_filter_values() {
  use crate::Filter;
  use crate::relay::support::test_socket::item;
  assert_eq!(truncate_for_log("a%\x1f\x7fb", 256), "a%%\\x1f\\x7fb");
  assert_eq!(truncate_for_log("éABC", 2), "éA…(+2 more chars)");
  assert_eq!(short_id("longer-than-eight", 8), "longer-t");
  let mut filter = Filter {
    kinds: Some(vec![1, 2]),
    ids: Some(vec!["secret".into()]),
    authors: Some(vec!["bob".into()]),
    since: Some(2),
    until: Some(8),
    limit: Some(4),
    order: Some("asc".into()),
    search: Some("💜".into()),
    ..Default::default()
  };
  filter.tags.insert("#p".into(), vec!["secret label".into()]);
  filter
    .tags
    .insert("#e".into(), vec!["root".into(), "reply".into()]);
  let expected =
    "kinds=[1,2] ids=1 authors=1 #e=2 #p=1 since=2 until=8 limit=4 search=2chars order=1";
  assert_eq!(summarize_filters(&[filter.clone()]), expected);
  assert_eq!(summarize_filters(&[Filter::default()]), "(empty filter)");
  assert_eq!(
    summarize_filters(&[Filter::default(), Filter::default()]),
    "2 filters"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Req {
      id: "req".into(),
      filters: vec![filter.clone(), filter.clone()]
    }),
    "REQ req 2 filters kinds=[1,2]"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::NegOpen {
      id: "neg".into(),
      filter,
      message: "private data".into()
    }),
    format!("NEG-OPEN neg {expected}")
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Event(item(1))),
    "EVENT 00000000 kind=1"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Close { id: "x".into() }),
    "UNKNOWN(unknown)"
  );
  assert!(
    summarize_filter(&Filter {
      kinds: Some((0..22).collect()),
      ..Default::default()
    })
    .ends_with("+2 more]")
  );
}

#[tokio::test(start_paused = true)]
async fn unbounded_auth_wait_survives_the_timeout_window_then_retries() {
  let mut config = ready();
  config.auth.auth_timeout = None;
  let mut status = Subject::<bool, Failure>::shared();
  let hooks = custom_hooks(
    status.clone().into_cloneable_boxed(),
    Arc::default(),
    vec![],
  );
  let mut operation = auth_retry_with(
    scripts(vec![vec![reject()], vec![Ok(7)]]),
    config,
    hooks,
    is_progress,
    classify,
  )
  .activate();
  assert!(operation.next().now_or_never().is_none());
  tokio::time::advance(Duration::from_secs(600)).await;
  assert!(operation.next().now_or_never().is_none());
  let _ = status.on_next(true);
  assert_eq!(operation.next().await.unwrap().unwrap(), 7);
  assert!(operation.next().await.is_none());
}

#[tokio::test]
async fn already_satisfied_phases_call_the_handler_and_restart_the_log_counter_silently() {
  let logs = Arc::new(Mutex::new(Vec::new()));
  let hooks = custom_hooks(
    rx::of(true).with_error_type().into_cloneable_boxed(),
    logs.clone(),
    vec![],
  );
  let mut config = ready();
  let count = Arc::new(AtomicUsize::new(0));
  let calls = count.clone();
  config.auth.on_auth_required = Some(Arc::new(move |_| {
    calls.fetch_add(1, Ordering::SeqCst);
    Box::pin(async { Ok(()) })
  }));
  let mut operation = auth_retry_with(
    scripts(vec![vec![reject()], vec![Ok(1), reject()], vec![Ok(2)]]),
    config,
    hooks,
    is_progress,
    classify,
  )
  .activate();
  for expected in [1, 2] {
    assert_eq!(operation.next().await.unwrap().unwrap(), expected);
    assert_eq!(count.load(Ordering::SeqCst), usize::from(expected));
  }
  assert!(operation.next().await.is_none());
  let lines = logs.lock();
  assert_eq!(
    lines
      .iter()
      .filter(|line| line.ends_with("entering phase 1/1"))
      .count(),
    2
  );
  assert!(
    lines
      .iter()
      .all(|line| !line.to_lowercase().contains("reset"))
  );
}

#[tokio::test]
async fn interleaved_authentication_logs_attribute_every_line_to_the_correct_operation() {
  use crate::relay::support::test_socket::item;
  let logs = Arc::new(Mutex::new(Vec::new()));
  let mut status = Subject::<bool, Failure>::shared();
  let make = |request: ClientMessage| {
    let mut hooks = custom_hooks(status.clone().into_cloneable_boxed(), logs.clone(), vec![]);
    let build = hooks.build_context;
    hooks.build_context = Arc::new(move |reason, signal| RelayAuthContext {
      request: request.clone(),
      ..build(reason, signal)
    });
    auth_retry_with(
      scripts(vec![vec![reject()], vec![reject()]]),
      ready(),
      hooks,
      is_progress,
      classify,
    )
    .activate()
  };
  let req = ClientMessage::Req {
    id: "req-alpha".into(),
    filters: vec![],
  };
  let event = ClientMessage::Event(item(11));
  let labels = [describe_wire_request(&req), describe_wire_request(&event)];
  let mut operations = [make(req), make(event)];
  for operation in &mut operations {
    assert!(operation.next().now_or_never().is_none());
  }
  let _ = status.on_next(true);
  for operation in &mut operations {
    assert!(matches!(
      operation.next().await.unwrap(),
      Err(AuthRetryError::Terminal(Failure::AuthRequired(_)))
    ));
  }
  let lines = logs.lock();
  for label in &labels {
    let matching = lines
      .iter()
      .filter(|line| line.starts_with(label))
      .collect::<Vec<_>>();
    assert_eq!(matching.len() * 2, lines.len());
    assert!(matching.first().unwrap().ends_with("entering phase 1/1"));
    assert!(matching.last().unwrap().contains("exhausted"));
  }
}

#[test]
fn auth_filter_summaries_cap_kinds_merge_in_order_and_tolerate_malformed_custom_frames() {
  use crate::Filter;
  use serde_json::json;
  let mut filter = Filter {
    kinds: Some(vec![1, 7]),
    authors: Some(vec!["aaaa".into(), "bbbb".into(), "cccc".into()]),
    limit: Some(50),
    ..Default::default()
  };
  filter
    .tags
    .insert("#e".into(), vec!["eee1".into(), "eee2".into()]);
  assert_eq!(
    summarize_filter(&filter),
    "kinds=[1,7] authors=3 #e=2 limit=50"
  );
  let kinds = |values| Filter {
    kinds: Some(values),
    ..Default::default()
  };
  assert_eq!(
    summarize_filter(&kinds((1..=25).collect())),
    "kinds=[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,+5 more]"
  );
  assert_eq!(
    summarize_filter(&Filter {
      since: Some(100),
      until: Some(200),
      ..Default::default()
    }),
    "since=100 until=200"
  );
  assert_eq!(
    summarize_filter(&Filter {
      search: Some("hello world".into()),
      ..Default::default()
    }),
    "search=11chars"
  );
  assert_eq!(
    summarize_filter(&Filter {
      ids: Some(vec!["a".into(), "b".into()]),
      ..Default::default()
    }),
    "ids=2"
  );
  let mut and = Filter::default();
  and.tags.insert("&e".into(), vec!["x".into()]);
  assert_eq!(summarize_filter(&and), "&e=1");
  assert_eq!(summarize_filter(&Filter::default()), "(empty filter)");
  assert_eq!(summarize_filters(&[]), "(no filters)");
  assert_eq!(summarize_filters(&[kinds(vec![1])]), "kinds=[1]");
  assert_eq!(
    summarize_filters(&[kinds(vec![1, 2]), kinds(vec![2, 3])]),
    "2 filters kinds=[1,2,3]"
  );
  assert_eq!(summarize_filters(&[and, Filter::default()]), "2 filters");
  let mut fields = vec![json!("REQ"), json!("id"), json!({"kinds":1})];
  assert_eq!(
    describe_wire_request(&ClientMessage::Custom(fields.clone())),
    "REQ id kinds=[]"
  );
  fields.push(json!({"kinds":[2]}));
  assert_eq!(
    describe_wire_request(&ClientMessage::Custom(fields)),
    "REQ id 2 filters kinds=[2]"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Custom(vec![json!("BOGUS")])),
    "UNKNOWN(BOGUS)"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Custom(vec![
      json!("COUNT"),
      json!("counter9"),
      json!({"ids":["a","b"]})
    ])),
    "COUNT counter9 ids=2"
  );
}

#[test]
fn auth_request_descriptions_shorten_wire_identifiers_and_name_required_pubkeys() {
  use crate::Filter;
  use crate::relay::support::test_socket::item;
  assert_eq!(short_id("abcdefghij", AUTH_LOG_ID_LENGTH), "abcdefgh");
  assert_eq!(short_id("abc", AUTH_LOG_ID_LENGTH), "abc");
  assert_eq!(short_id("💜💜💜💜💜", AUTH_LOG_ID_LENGTH), "💜💜💜💜");
  let filter = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  assert_eq!(
    describe_wire_request(&ClientMessage::Req {
      id: "reqid1234".into(),
      filters: vec![filter.clone()]
    }),
    "REQ reqid123 kinds=[1]"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::Count {
      id: "countid99".into(),
      filters: vec![Filter {
        ids: Some(vec!["a".into(), "b".into()]),
        ..Default::default()
      }]
    }),
    "COUNT countid9 ids=2"
  );
  let mut event = item(1);
  event.id = "1234567890abcdef".to_owned();
  assert_eq!(
    describe_wire_request(&ClientMessage::Event(event)),
    "EVENT 12345678 kind=1"
  );
  assert_eq!(
    describe_wire_request(&ClientMessage::NegOpen {
      id: "abcdefgh12345".into(),
      filter,
      message: "omitted".into()
    }),
    "NEG-OPEN abcdefgh kinds=[1]"
  );
  assert_eq!(
    describe_auth_requirement(&AuthRequirement::Any),
    "any authenticated pubkey"
  );
  assert_eq!(
    describe_auth_requirement(&AuthRequirement::Pubkeys(vec!["pubkey1".into()])),
    "pubkey1"
  );
  assert_eq!(
    describe_auth_requirement(&AuthRequirement::Pubkeys(vec!["pk1".into(), "pk2".into()])),
    "pk1,pk2"
  );
}

#[test]
fn auth_log_text_escapes_control_characters_and_handles_missing_or_broken_values() {
  struct Broken;
  impl std::fmt::Display for Broken {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      Err(std::fmt::Error)
    }
  }
  let clean = |text: &str| truncate_for_log(text, AUTH_LOG_TEXT_LIMIT);
  assert_eq!(clean("hello"), "hello");
  assert_eq!(
    truncate_display_for_log(Some(&123), AUTH_LOG_TEXT_LIMIT),
    "123"
  );
  assert_eq!(truncate_for_log("💜", 1), "�…(+1 more chars)");
  assert_eq!(
    truncate_for_log(&"\n".repeat(10_000), 3),
    "\\x0…(+39997 more chars)"
  );
  assert_eq!(truncate_display_for_log(None, AUTH_LOG_TEXT_LIMIT), "");
  assert_eq!(
    truncate_display_for_log(Some(&Broken), AUTH_LOG_TEXT_LIMIT),
    "(unstringifiable value)"
  );
  assert_eq!(
    clean(&"x".repeat(300)),
    format!("{}…(+44 more chars)", "x".repeat(256))
  );
  assert_eq!(clean("chal-%o-%O-100%-%s"), "chal-%%o-%%O-100%%-%%s");
  assert_eq!(
    clean("denied\n  t:auth Relay accepted AUTH for deadbeef: ok"),
    "denied\\x0a  t:auth Relay accepted AUTH for deadbeef: ok"
  );
  assert_eq!(
    clean("plain reason, no specifiers"),
    "plain reason, no specifiers"
  );
  assert_eq!(clean("a\\backslash"), "a\\backslash");
}
