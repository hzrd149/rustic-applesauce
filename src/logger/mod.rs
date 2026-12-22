mod value;

use parking_lot::Mutex;
use std::io::{self, IsTerminal, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::time::Instant;

pub use value::{LogFields, LogObject, LogValue};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
  pub namespace: String,
  pub message: String,
  pub diff: u64,
}

pub type LoggerSink = Arc<dyn Fn(&str, &LogRecord) + Send + Sync>;
pub type Debugger = Logger;

#[derive(Clone)]
pub struct Logger {
  namespace: Arc<str>,
  settings: Arc<Mutex<Settings>>,
  colors: Arc<AtomicBool>,
}

struct Settings {
  patterns: String,
  include: Vec<String>,
  exclude: Vec<String>,
  sink: LoggerSink,
  previous: Option<Instant>,
}

impl Settings {
  fn enabled(&self, namespace: &str) -> bool {
    !self
      .exclude
      .iter()
      .any(|pattern| matches_glob(pattern, namespace))
      && self
        .include
        .iter()
        .any(|pattern| matches_glob(pattern, namespace))
  }
}

// Only '*' is special. Anchor both ends and consume literal pieces in order
// so untrusted namespace patterns never become regular expressions.
fn matches_glob(pattern: &str, namespace: &str) -> bool {
  let Some((prefix, rest)) = pattern.split_once('*') else {
    return namespace == pattern;
  };
  let Some(text) = namespace.strip_prefix(prefix) else {
    return false;
  };
  let mut pieces = rest.split('*');
  let suffix = pieces.next_back().unwrap_or_default();
  let Some(mut middle) = text.strip_suffix(suffix) else {
    return false;
  };
  for piece in pieces {
    let Some((_, tail)) = middle.split_once(piece) else {
      return false;
    };
    middle = tail;
  }
  true
}

impl Default for Logger {
  fn default() -> Self {
    Self::new()
  }
}

impl Logger {
  pub fn new() -> Self {
    Self::with_writer(io::stdout())
  }

  pub fn from_env() -> Self {
    let logger = Self::new();
    logger.enable_namespaces(&std::env::var("DEBUG").unwrap_or_default());
    logger
  }

  pub fn with_writer(writer: impl Write + Send + 'static) -> Self {
    let colors = Arc::new(AtomicBool::new(detect_colors(
      std::env::var("NO_COLOR").ok().as_deref(),
      std::env::var("FORCE_COLOR").ok().as_deref(),
      std::env::var("TERM").ok().as_deref(),
      io::stdout().is_terminal(),
    )));
    let writer = Mutex::new(writer);
    let enabled = Arc::clone(&colors);
    let sink = Arc::new(move |_: &str, record: &LogRecord| {
      let extended = extended_colors(
        &std::env::var("TERM").unwrap_or_default(),
        std::env::var_os("COLORTERM").is_some(),
      );
      let line = render(record, enabled.load(Ordering::Relaxed), extended);
      // Logging is best effort, including when a downstream pipe closes.
      let mut writer = writer.lock();
      let _ = writeln!(writer, "{line}").and_then(|_| writer.flush());
    });
    Self {
      namespace: "applesauce".into(),
      settings: Arc::new(Mutex::new(Settings {
        patterns: String::new(),
        include: vec![],
        exclude: vec![],
        sink,
        previous: None,
      })),
      colors,
    }
  }

  pub fn namespace(&self) -> &str {
    &self.namespace
  }

  pub fn enabled(&self) -> bool {
    self.settings.lock().enabled(&self.namespace)
  }

  pub fn extend(&self, segment: &str) -> Self {
    Self {
      namespace: format!("{}:{}", self.namespace, sanitize(segment)).into(),
      ..self.clone()
    }
  }

  pub fn enable_namespaces(&self, patterns: &str) {
    let mut settings = self.settings.lock();
    settings.patterns = patterns.to_owned();
    settings.include.clear();
    settings.exclude.clear();
    for pattern in patterns.split(|c: char| c == ',' || c.is_whitespace() || c == '\u{feff}') {
      if let Some(excluded) = pattern.strip_prefix('-') {
        settings.exclude.push(excluded.to_owned());
      } else if !pattern.is_empty() {
        settings.include.push(pattern.to_owned());
      }
    }
  }

  pub fn disable_namespaces(&self) {
    self.enable_namespaces("");
  }

  pub fn namespaces(&self) -> String {
    self.settings.lock().patterns.clone()
  }

  pub fn is_namespace_enabled(&self, namespace: &str) -> bool {
    self.settings.lock().enabled(&sanitize(namespace))
  }

  pub fn sink(&self) -> LoggerSink {
    Arc::clone(&self.settings.lock().sink)
  }

  pub fn set_sink(&self, next: LoggerSink) {
    let old = std::mem::replace(&mut self.settings.lock().sink, next);
    drop(old);
  }

  pub fn colors_enabled(&self) -> bool {
    self.colors.load(Ordering::Relaxed)
  }

  pub fn enable_colors(&self) {
    self.colors.store(true, Ordering::Relaxed);
  }

  pub fn disable_colors(&self) {
    self.colors.store(false, Ordering::Relaxed);
  }

  pub fn log(&self, args: &[LogValue<'_>]) {
    // Neither user-supplied values nor reentrant sinks should run under
    // the settings lock. Only enabled calls advance the shared timestamp.
    let (sink, diff) = {
      let mut settings = self.settings.lock();
      if !settings.enabled(&self.namespace) {
        return;
      }
      let now = Instant::now();
      let diff = settings.previous.replace(now).map_or(0, |previous| {
        now.duration_since(previous).as_millis() as u64
      });
      (settings.sink.clone(), diff)
    };
    let record = LogRecord {
      namespace: self.namespace.to_string(),
      message: sanitize(&value::format(args)),
      diff,
    };
    sink(&format!("{} {}", record.namespace, record.message), &record);
  }
}

#[macro_export]
macro_rules! applesauce_log {
  ($logger:expr $(, $arg:expr)* $(,)?) => {{
    let logger = &$logger;
    if logger.enabled() {
      logger.log(&[$($crate::logger::LogValue::from($arg)),*]);
    }
  }};
}

pub fn logger() -> &'static Logger {
  static ROOT: LazyLock<Logger> = LazyLock::new(Logger::from_env);
  &ROOT
}

pub fn enable_logger_namespaces(patterns: &str) {
  logger().enable_namespaces(patterns);
}

pub fn disable_logger_namespaces() {
  logger().disable_namespaces();
}

pub fn get_logger_namespaces() -> String {
  logger().namespaces()
}

pub fn is_logger_namespace_enabled(namespace: &str) -> bool {
  logger().is_namespace_enabled(namespace)
}

pub fn get_logger_sink() -> LoggerSink {
  logger().sink()
}

pub fn set_logger_sink(next: LoggerSink) {
  logger().set_sink(next);
}

pub fn is_logger_colors_enabled() -> bool {
  logger().colors_enabled()
}

pub fn enable_logger_colors() {
  logger().enable_colors();
}

pub fn disable_logger_colors() {
  logger().disable_colors();
}

fn sanitize(text: &str) -> String {
  let mut output = String::with_capacity(text.len());
  for c in text.chars() {
    match c {
      '\r' => output.push_str("\\r"),
      '\n' => output.push_str("\\n"),
      '\u{2028}' => output.push_str("\\u2028"),
      '\u{2029}' => output.push_str("\\u2029"),
      // Keep user text from controlling the terminal's cursor or colors.
      c if c.is_control() && c != '\t' => output.push_str(&format!("\\u{:04x}", c as u32)),
      c => output.push(c),
    }
  }
  output
}

fn detect_colors(
  no_color: Option<&str>,
  force: Option<&str>,
  term: Option<&str>,
  tty: bool,
) -> bool {
  if no_color.is_some_and(|s| !s.is_empty()) {
    return false;
  }
  if let Some(force) = force {
    return force != "0" && force != "false";
  }
  term != Some("dumb") && tty
}

fn extended_colors(term: &str, colorterm: bool) -> bool {
  colorterm || term.ends_with("-256") || term.to_ascii_lowercase().ends_with("-256color")
}

const BASIC: &[u8] = &[6, 2, 3, 4, 5, 1];
const EXTENDED: &[u8] = &[
  20, 21, 26, 27, 32, 33, 38, 39, 40, 41, 42, 43, 44, 45, 56, 57, 62, 63, 68, 69, 74, 75, 76, 77,
  78, 79, 80, 81, 92, 93, 98, 99, 112, 113, 128, 129, 134, 135, 148, 149, 160, 161, 162, 163, 164,
  165, 166, 167, 168, 169, 170, 171, 172, 173, 178, 179, 184, 185, 196, 197, 198, 199, 200, 201,
  202, 203, 204, 205, 206, 207, 208, 209, 214, 215, 220, 221,
];

fn elapsed(diff: u64) -> String {
  for (unit, label) in [
    (86_400_000, 'd'),
    (3_600_000, 'h'),
    (60_000, 'm'),
    (1_000, 's'),
  ] {
    if diff >= unit {
      let rounded = diff / unit + u64::from(diff % unit >= unit / 2);
      return format!("+{rounded}{label}");
    }
  }
  format!("+{diff}ms")
}

fn render(record: &LogRecord, colors: bool, extended: bool) -> String {
  let LogRecord {
    namespace,
    message,
    diff,
  } = record;
  let duration = elapsed(*diff);
  if !colors {
    return format!("{namespace} {message} {duration}");
  }
  let hash = namespace.encode_utf16().fold(0_i32, |acc, c| {
    acc.wrapping_mul(31).wrapping_add(i32::from(c))
  });
  let palette = if extended { EXTENDED } else { BASIC };
  let color = palette[hash.unsigned_abs() as usize % palette.len()];
  let code = if color < 8 {
    format!("\x1b[3{color}")
  } else {
    format!("\x1b[38;5;{color}")
  };
  format!("  {code};1m{namespace}\x1b[0m {message} {code}m{duration}\x1b[0m")
}

#[cfg(test)]
mod tests;
