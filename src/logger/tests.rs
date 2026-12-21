use super::*;
use serde_json::{Value, json};
use std::cell::Cell;
use std::fmt;
use std::time::Duration;

type Captured = Arc<Mutex<Vec<(String, LogRecord)>>>;

fn recording() -> (Logger, Captured) {
  let log = Logger::new();
  let calls = Captured::default();
  let records = calls.clone();
  log.set_sink(Arc::new(move |message, record| {
    records.lock().push((message.to_owned(), record.clone()));
  }));
  log.enable_namespaces("applesauce*");
  (log, calls)
}

fn capture(args: &[LogValue<'_>]) -> String {
  let (log, calls) = recording();
  log.log(args);
  calls.lock().remove(0).0
}

#[test]
fn module_logger_controls_existing_children_and_restores_sink() {
  struct Restore {
    namespaces: String,
    sink: LoggerSink,
    colors: bool,
    previous: Option<Instant>,
  }
  impl Drop for Restore {
    fn drop(&mut self) {
      enable_logger_namespaces(&self.namespaces);
      set_logger_sink(self.sink.clone());
      logger().colors.store(self.colors, Ordering::Relaxed);
      logger().settings.lock().previous = self.previous;
    }
  }

  fn with_capture<T>(run: impl FnOnce(&Mutex<Vec<String>>) -> T) -> T {
    let _restore = Restore {
      namespaces: get_logger_namespaces(),
      sink: get_logger_sink(),
      colors: is_logger_colors_enabled(),
      previous: logger().settings.lock().previous,
    };
    let messages = Arc::new(Mutex::new(Vec::new()));
    let output = messages.clone();
    set_logger_sink(Arc::new(move |message, _| {
      output.lock().push(message.to_owned())
    }));
    run(&messages)
  }
  let original_namespaces = get_logger_namespaces();
  let original_sink = get_logger_sink();
  let child: Debugger = logger().extend("child");
  let failure: Result<(), &str> = with_capture(|messages| {
    disable_logger_namespaces();
    assert_eq!(get_logger_namespaces(), "");
    child.log(&["silent".into()]);
    assert_eq!(child.namespace(), "applesauce:child");
    assert!(!child.enabled());
    assert!(messages.lock().is_empty());

    enable_logger_namespaces("applesauce:child");
    assert_eq!(get_logger_namespaces(), "applesauce:child");
    assert!(is_logger_namespace_enabled(child.namespace()));
    assert!(child.enabled());
    applesauce_log!(child, "hello %s", "world");
    assert_eq!(messages.lock().as_slice(), ["applesauce:child hello world"]);
    enable_logger_colors();
    assert!(is_logger_colors_enabled());
    disable_logger_colors();
    assert!(!is_logger_colors_enabled());

    Err("capture failed")
  });
  assert_eq!(failure, Err("capture failed"));
  assert_eq!(get_logger_namespaces(), original_namespaces);
  assert!(Arc::ptr_eq(&get_logger_sink(), &original_sink));
}

#[test]
fn namespace_globs_are_anchored_literal_and_dynamically_excluded() {
  let log = Logger::default();
  let child = log.extend("relay").extend("auth");
  assert!(!log.enabled());
  log.enable_namespaces("applesauce:*,-applesauce:private*");
  assert!(log.is_namespace_enabled("applesauce:relay"));
  assert!(child.enabled());
  assert!(!log.is_namespace_enabled("applesauce:private"));
  assert!(!log.is_namespace_enabled("applesauce:private:keys"));
  log
    .clone()
    .enable_namespaces("other:* applesauce:private:keys");
  assert!(!child.enabled());
  assert!(log.is_namespace_enabled("applesauce:private:keys"));
  log.enable_namespaces(",, ,a.*b+[x]**z\u{feff}applesauce:relay:auth");
  assert!(child.enabled());
  assert!(log.is_namespace_enabled("a.b+[x]z"));
  assert!(log.is_namespace_enabled("a.textb+[x]tailz"));
  assert!(!log.is_namespace_enabled("a.mb+xz"));
  assert!(!log.is_namespace_enabled("a.b+[x]zz!"));
  assert!(!log.is_namespace_enabled("xa.b+[x]z"));
  log.enable_namespaces("*, -applesauce:relay*");
  assert!(!child.enabled());
  assert!(log.enabled());
  assert!(!Logger::new().enabled());
}

#[test]
fn disabled_namespace_never_evaluates_or_inspects_values() {
  struct Observable<'a>(&'a Cell<bool>);
  impl LogObject for Observable<'_> {
    fn fields(&self) -> Option<LogFields<'_>> {
      self.0.set(true);
      None
    }
  }
  let (log, calls) = recording();
  let evaluated = Cell::new(false);
  let inspected = Cell::new(false);
  let arg = Observable(&inspected);
  for enabled in [false, true] {
    if enabled {
      log.enable_namespaces("*");
    } else {
      log.disable_namespaces();
    }
    log.log(&["value %o".into(), LogValue::Object(&arg)]);
    applesauce_log!(log, evaluated.replace(true));
    assert_eq!(evaluated.get(), enabled);
    assert_eq!(inspected.get(), enabled);
    assert_eq!(calls.lock().len(), if enabled { 2 } else { 0 });
  }
  assert_eq!(calls.lock()[0].0, "applesauce value [Uninspectable]");
  assert_eq!(
    capture(&["%j".into(), LogValue::Object(&arg)]),
    "applesauce [Circular]"
  );
}

#[tokio::test(start_paused = true)]
async fn records_keep_flat_text_and_elapsed_time_shared_across_children() {
  let (log, calls) = recording();
  let child = log.extend("relay");
  applesauce_log!(log, "hello %s", "world");
  tokio::time::advance(Duration::from_millis(12)).await;
  log.disable_namespaces();
  child.log(&["ignored".into()]);
  tokio::time::advance(Duration::from_millis(8)).await;
  log.enable_namespaces("*");
  applesauce_log!(child, "connected");
  let calls = calls.lock();
  assert_eq!(calls.len(), 2);
  assert_eq!(calls[0].0, "applesauce hello world");
  assert_eq!(
    calls[0].1,
    LogRecord {
      namespace: "applesauce".into(),
      message: "hello world".into(),
      diff: 0,
    }
  );
  assert_eq!(calls[1].1.namespace, "applesauce:relay");
  assert_eq!(calls[1].1.diff, 20);
}

#[test]
fn a_sink_can_reconfigure_its_logger_during_delivery() {
  let (log, calls) = recording();
  let prior = log.sink();
  let child = log.extend("inner");
  log.set_sink(Arc::new(move |_, _| {
    child.set_sink(prior.clone());
    applesauce_log!(child, "nested");
  }));
  applesauce_log!(log, "outer");
  assert_eq!(calls.lock()[0].0, "applesauce:inner nested");
}

#[test]
fn logger_formats_placeholders_and_preserves_extra_arguments() {
  let (log, calls) = recording();
  applesauce_log!(
    log,
    "%s %d %o %O %j %%",
    "text",
    42,
    &json!({"a":1}),
    &json!([2]),
    &json!({"b":true})
  );
  applesauce_log!(log, LogValue::Error(&"Error: broken"), "extra", 7);
  applesauce_log!(log, "%% %s %s %% %n", "ok");
  applesauce_log!(log);
  applesauce_log!(
    log,
    "%s %d %o %j %%",
    &json!([1, null, "x"]),
    " 0x10 ",
    &json!({"a":true,"b":null}),
    &json!({"c":"🤗"})
  );
  let calls = calls.lock();
  assert_eq!(
    calls[0].0,
    r#"applesauce text 42 { a: 1 } [ 2 ] {"b":true} %"#
  );
  assert_eq!(calls[1].0, "applesauce Error: broken extra 7");
  assert_eq!(calls[2].0, "applesauce % ok %s % %n");
  assert_eq!(calls[3].0, "applesauce ");
  assert_eq!(
    calls[4].0,
    r#"applesauce 1,,x 16 { a: true, b: null } {"c":"🤗"} %"#
  );
}

#[test]
fn logger_matches_javascript_numeric_and_json_coercion() {
  let (log, calls) = recording();
  applesauce_log!(
    log,
    "%d %d %d %d %d %d %d %d",
    true,
    false,
    LogValue::Null,
    "0b101",
    "-Infinity",
    &json!(["1"]),
    &json!({}),
    ""
  );
  applesauce_log!(
    log,
    "%o %o %j %o %s %d %j",
    "t",
    LogValue::BigInt(44),
    LogValue::BigInt(44),
    LogValue::Symbol("x"),
    LogValue::Symbol("x"),
    LogValue::Symbol("x"),
    LogValue::Symbol("x")
  );
  applesauce_log!(
    log,
    "%d %d %d %d %d %d %d %d",
    "Infinity",
    "inf",
    "0o17",
    "5.5e3",
    -0.0,
    1e-8,
    1e21,
    LogValue::BigInt(-14)
  );
  applesauce_log!(
    log,
    "%j %j %j %j %j %s",
    f64::NAN,
    &json!([1, "ok"]),
    LogValue::Error(&"err"),
    LogValue::Getter,
    "string",
    LogValue::Host("Window")
  );
  let fields = [("omit", LogValue::Symbol("x")), ("n", 1.into())];
  applesauce_log!(log, "%j", LogValue::Object(&fields));
  applesauce_log!(
    log, 1i8, 2i16, 3i32, 4i64, 5isize, 6u8, 7u16, 8u32, 9u64, 10usize, 11f32, 12f64
  );
  let calls = calls.lock();
  assert_eq!(calls[0].0, "applesauce 1 0 0 5 -Infinity 1 NaN 0");
  assert_eq!(
    calls[1].0,
    "applesauce 't' 44n [Circular] Symbol(x) Symbol(x) NaN undefined"
  );
  assert_eq!(
    calls[2].0,
    "applesauce Infinity NaN 15 5500 0 1e-8 1e+21 -14"
  );
  assert_eq!(
    calls[3].0,
    r#"applesauce null [1,"ok"] {} "[Getter]" "string" [object Window]"#
  );
  assert_eq!(calls[4].0, r#"applesauce {"n":1}"#);
  assert_eq!(calls[5].0, "applesauce 1 2 3 4 5 6 7 8 9 10 11 12");
  assert_eq!(
    capture(&[
      "%d %d %d %d %d %j".into(),
      "0x".into(),
      "0x+1".into(),
      "0o18".into(),
      "0x100000000000000000000000000000000".into(),
      LogValue::Undefined,
      LogValue::Undefined,
    ]),
    "applesauce NaN NaN NaN 3.402823669209385e+38 NaN undefined"
  );
}

#[test]
fn logger_errors_use_display_without_a_debug_stack() {
  #[derive(thiserror::Error, Debug)]
  #[error("TypeError: Relay does not support NIP-77")]
  struct Unsupported;
  let error = LogValue::Error(&Unsupported);
  let text = "TypeError: Relay does not support NIP-77";
  assert_eq!(capture(&[error]), format!("applesauce {text}"));
  assert_eq!(
    capture(&["Dropped relay".into(), error]),
    format!("applesauce Dropped relay {text}")
  );
  assert_eq!(
    capture(&["Failure: %o".into(), error]),
    format!("applesauce Failure: {text}")
  );
  assert_eq!(
    capture(&[LogValue::Object(&[("error", error)])]),
    format!("applesauce {{ error: {text} }}")
  );
}

#[test]
fn logger_contains_failed_coercions_and_unreadable_properties() {
  struct Broken;
  impl fmt::Display for Broken {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
      Err(fmt::Error)
    }
  }
  struct Hostile;
  impl LogObject for Hostile {
    fn fields(&self) -> Option<LogFields<'_>> {
      panic!("property provider failed")
    }
  }
  impl fmt::Display for Hostile {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
      panic!("display failed")
    }
  }
  let getter = LogValue::Object(&[("value", LogValue::Getter)]);
  assert_eq!(
    capture(&[
      "%s %d %o".into(),
      LogValue::Error(&Broken),
      LogValue::Symbol("x"),
      getter
    ]),
    "applesauce [Unformattable] NaN { value: [Getter] }"
  );
  let hostile = LogValue::Error(&Hostile);
  let object = LogValue::Object(&Hostile);
  assert_eq!(
    capture(&["%s %d %j %o".into(), hostile, hostile, object, object]),
    "applesauce [Unformattable] NaN [Circular] [Uninspectable]"
  );
  assert_eq!(capture(&[hostile]), "applesauce [Unformattable]");
  assert_eq!(
    capture(&[LogValue::Object(&[
      ("first", 1.into()),
      ("bad", object),
      ("error", hostile),
      ("last", 2.into()),
    ])]),
    "applesauce { first: 1, bad: [Uninspectable], error: [Unformattable], last: 2 }"
  );
}

#[test]
fn logger_expands_shared_siblings_once_and_detects_ancestors() {
  struct Cycle(Value);
  impl LogObject for Cycle {
    fn fields(&self) -> Option<LogFields<'_>> {
      Some(Box::new(
        [
          ("a", (&self.0).into()),
          ("b", (&self.0).into()),
          ("self", LogValue::Object(self)),
        ]
        .into_iter(),
      ))
    }
  }
  let value = Cycle(json!({"id":1}));
  assert_eq!(
    capture(&[LogValue::Object(&value)]),
    "applesauce { a: { id: 1 }, b: [Ref], self: [Circular] }"
  );
  assert_eq!(
    capture(&["%j".into(), LogValue::Object(&value)]),
    "applesauce [Circular]"
  );
  let array = json!([1.0, ["two", null, 3]]);
  let fields = [("a", (&array).into()), ("b", (&array).into())];
  assert_eq!(
    capture(&[LogValue::Object(&fields)]),
    "applesauce { a: [ 1, [ 'two', null, 3 ] ], b: [Ref] }"
  );
  assert_eq!(
    capture(&["%j".into(), LogValue::Object(&fields)]),
    r#"applesauce {"a":[1,["two",null,3]],"b":[1,["two",null,3]]}"#
  );
  assert_eq!(
    capture(&["%s".into(), (&array).into()]),
    "applesauce 1,two,,3"
  );

  struct Branch(Box<dyn LogObject>);
  impl LogObject for Branch {
    fn fields(&self) -> Option<LogFields<'_>> {
      let child = LogValue::Object(self.0.as_ref());
      Some(Box::new([("left", child), ("right", child)].into_iter()))
    }
  }
  let mut root: Box<dyn LogObject> = Box::new([("leaf", true.into())]);
  for _ in 0..24 {
    root = Box::new(Branch(root));
  }
  let message = capture(&["shared".into(), LogValue::Object(root.as_ref())]);
  assert!(message.contains("right: [Ref]"));
  assert!(message.len() < 15_000);
  assert_eq!(
    capture(&["%j".into(), LogValue::Object(root.as_ref())]),
    "applesauce [Circular]"
  );
}

#[test]
fn logger_bounds_inspection_depth_width_strings_and_total_work() {
  let mut nested = json!({"leaf":true});
  for _ in 0..1_000 {
    nested = Value::Object(serde_json::Map::from_iter([("next".into(), nested)]));
  }
  assert_eq!(
    capture(&[(&nested).into()]),
    "applesauce { next: { next: { next: { next: { next: [Object] } } } } }"
  );
  for _ in 0..1_000 {
    nested = nested["next"].take();
  }
  assert_eq!(nested, json!({"leaf":true}));
  let mut nested = json!("value");
  for _ in 0..10_000 {
    nested = Value::Array(vec![nested]);
  }
  assert_eq!(
    capture(&["%s".into(), (&nested).into()]),
    "applesauce value"
  );
  assert_eq!(
    capture(&["%j".into(), (&nested).into()]),
    format!(
      "applesauce {}\"value\"{}",
      "[".repeat(10_000),
      "]".repeat(10_000)
    )
  );
  for _ in 0..10_000 {
    nested = nested[0].take();
  }
  assert_eq!(nested, json!("value"));
  assert_eq!(
    capture(&[(&json!([[[[[[]]]]]])).into()]),
    "applesauce [ [ [ [ [ [Array] ] ] ] ] ]"
  );
  assert_eq!(
    capture(&[(&json!([[], []])).into()]),
    "applesauce [ [  ], [  ] ]"
  );
  let array = Value::Array((0..100_000).map(Value::from).collect());
  assert!(capture(&[(&array).into()]).ends_with(", 49, ... 99950 more ]"));

  struct Wide(Vec<String>);
  impl LogObject for Wide {
    fn fields(&self) -> Option<LogFields<'_>> {
      Some(Box::new(
        self
          .0
          .iter()
          .enumerate()
          .map(|(i, key)| (key.as_str(), i.into())),
      ))
    }
  }
  let wide = Wide((0..100_000).map(|i| format!("key{i}")).collect());
  assert!(capture(&[LogValue::Object(&wide)]).ends_with("key49: 49, ... }"));
  let matrix = json!(vec![vec!["x".repeat(100); 50]; 50]);
  assert!(capture(&[(&matrix).into()]).len() < 15_000);
  let long = "💡".repeat(501);
  assert_eq!(
    capture(&["%o".into(), (&long).into()]),
    format!("applesauce '{}...'", "💡".repeat(500))
  );
}

#[test]
fn logger_host_objects_and_getters_stay_opaque() {
  let host = LogValue::Host("HTMLDivElement");
  assert_eq!(
    capture(&["container %o".into(), host]),
    "applesauce container [HTMLDivElement]"
  );
  assert_eq!(
    capture(&[LogValue::Object(&[
      ("ref", host),
      ("lazy", LogValue::Getter)
    ])]),
    "applesauce { ref: [HTMLDivElement], lazy: [Getter] }"
  );
}

#[test]
fn logger_escapes_delimiters_and_terminal_controls_in_names_and_messages() {
  let (root, calls) = recording();
  applesauce_log!(
    root,
    "challenge=%s",
    "%s%n\r\nforged",
    "extra\u{2028}forged\u{2029}line"
  );
  applesauce_log!(root.extend("bad\nname\x1b"), "one\tline\x1b[0m");
  let calls = calls.lock();
  assert_eq!(
    calls[0].0,
    r"applesauce challenge=%s%n\r\nforged extra\u2028forged\u2029line"
  );
  assert_eq!(
    calls[1].0,
    "applesauce:bad\\nname\\u001b one\tline\\u001b[0m"
  );
  assert_eq!(calls[1].1.namespace, r"applesauce:bad\nname\u001b");
}

#[tokio::test(start_paused = true)]
async fn logger_default_sink_uses_stable_ansi_then_plain_output() {
  struct Buffer(Arc<Mutex<Vec<u8>>>);
  impl Write for Buffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
      self.0.lock().write(data)
    }
    fn flush(&mut self) -> io::Result<()> {
      Ok(())
    }
  }
  let captured: Arc<Mutex<Vec<u8>>> = Arc::default();
  let log = Logger::with_writer(Buffer(captured.clone()));
  log.enable_namespaces("applesauce:*");
  log.enable_colors();
  let child = log.extend("relay");
  applesauce_log!(child, "one");
  tokio::time::advance(Duration::from_millis(1500)).await;
  applesauce_log!(child, "two");
  log.disable_colors();
  applesauce_log!(child, "three");
  let text = String::from_utf8(captured.lock().clone()).unwrap();
  let lines: Vec<_> = text.lines().collect();
  assert_eq!(lines.len(), 3);
  assert!(lines[0].starts_with("  \x1b["));
  assert!(lines[0].contains("applesauce:relay\x1b[0m one "));
  assert!(lines[0].ends_with("+0ms\x1b[0m"));
  assert!(lines[1].ends_with("+2s\x1b[0m"));
  assert_eq!(lines[0].split('m').next(), lines[1].split('m').next());
  assert_eq!(lines[2], "applesauce:relay three +0ms");
}

#[test]
fn logger_palettes_use_utf16_hashes_and_environment_precedence() {
  let record = LogRecord {
    namespace: "applesauce:💡".into(),
    message: "emoji".into(),
    diff: 0,
  };
  assert_eq!(
    render(&record, true, false),
    "  \x1b[31;1mapplesauce:💡\x1b[0m emoji \x1b[31m+0ms\x1b[0m"
  );
  assert_eq!(
    render(&record, true, true),
    "  \x1b[38;5;185;1mapplesauce:💡\x1b[0m emoji \x1b[38;5;185m+0ms\x1b[0m"
  );
  assert_eq!(render(&record, false, true), "applesauce:💡 emoji +0ms");
  assert!(!detect_colors(Some("yes"), Some("1"), None, true));
  assert!(!detect_colors(None, Some("false"), None, true));
  assert!(!detect_colors(None, Some("0"), None, true));
  assert!(detect_colors(Some(""), Some("1"), Some("dumb"), false));
  assert!(!detect_colors(None, None, Some("dumb"), true));
  assert!(detect_colors(None, None, None, true));
  assert!(!extended_colors("", false));
  assert!(extended_colors("", true));
  assert!(extended_colors("xterm-256", false));
  assert!(extended_colors("xterm-256COLOR", false));
  assert_eq!(elapsed(999), "+999ms");
  assert_eq!(elapsed(1_499), "+1s");
  assert_eq!(elapsed(90_000), "+2m");
  assert_eq!(elapsed(3_600_000), "+1h");
  assert_eq!(elapsed(86_400_000), "+1d");
}
