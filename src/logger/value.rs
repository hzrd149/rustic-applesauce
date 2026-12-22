use serde_json::{Map, Value};
use std::collections::HashSet;
use std::fmt::{Display, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};

const MAX_DEPTH: usize = 5;
const MAX_ENTRIES: usize = 50;
const MAX_LENGTH: usize = 10_000;
const MAX_STRING: usize = 1_000;

pub type LogFields<'a> = Box<dyn Iterator<Item = (&'a str, LogValue<'a>)> + 'a>;

// Borrow descriptors instead of eagerly serializing the object. This lets
// callers describe shared or recursive state without reading getters.
pub trait LogObject {
  fn fields(&self) -> Option<LogFields<'_>>;
}

impl LogObject for Map<String, Value> {
  fn fields(&self) -> Option<LogFields<'_>> {
    Some(Box::new(
      self.iter().map(|(key, value)| (key.as_str(), value.into())),
    ))
  }
}

impl<const N: usize> LogObject for [(&str, LogValue<'_>); N] {
  fn fields(&self) -> Option<LogFields<'_>> {
    Some(Box::new(self.iter().copied()))
  }
}

#[derive(Clone, Copy)]
pub enum LogValue<'a> {
  Undefined,
  Null,
  Bool(bool),
  Number(f64),
  BigInt(i128),
  String(&'a str),
  Symbol(&'a str),
  Error(&'a dyn Display),
  Array(&'a [Value]),
  Object(&'a dyn LogObject),
  Host(&'a str),
  Getter,
}

impl<'a> From<&'a Value> for LogValue<'a> {
  fn from(value: &'a Value) -> Self {
    match value {
      Value::Null => Self::Null,
      Value::Bool(v) => Self::Bool(*v),
      Value::Number(v) => Self::Number(v.as_f64().unwrap_or(f64::NAN)),
      Value::String(v) => Self::String(v),
      Value::Array(v) => Self::Array(v),
      Value::Object(v) => Self::Object(v),
    }
  }
}

impl<'a> From<&'a str> for LogValue<'a> {
  fn from(value: &'a str) -> Self {
    Self::String(value)
  }
}

impl<'a> From<&'a String> for LogValue<'a> {
  fn from(value: &'a String) -> Self {
    Self::String(value)
  }
}

impl From<bool> for LogValue<'_> {
  fn from(value: bool) -> Self {
    Self::Bool(value)
  }
}

macro_rules! numbers {
  ($($ty:ty),*) => {$(
    impl From<$ty> for LogValue<'_> {
      fn from(value: $ty) -> Self {
        Self::Number(value as f64)
      }
    }
  )*};
}

numbers!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize, f32, f64);

fn number(value: f64) -> String {
  if value == 0.0 {
    return "0".into();
  }
  if value.is_infinite() {
    return if value.is_sign_negative() {
      "-Infinity"
    } else {
      "Infinity"
    }
    .into();
  }
  if value.abs() >= 1e21 {
    return format!("{value:e}").replace('e', "e+");
  }
  if value.abs() < 1e-6 {
    return format!("{value:e}");
  }
  value.to_string()
}

fn to_number(input: &str) -> f64 {
  let text = input.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  match text {
    "" => return 0.0,
    "Infinity" | "+Infinity" => return f64::INFINITY,
    "-Infinity" => return f64::NEG_INFINITY,
    _ => {}
  }
  let radix = match text.as_bytes() {
    [b'0', b'x' | b'X', ..] => 16,
    [b'0', b'b' | b'B', ..] => 2,
    [b'0', b'o' | b'O', ..] => 8,
    _ => {
      if text.contains(['i', 'I']) {
        return f64::NAN;
      }
      return text.parse().unwrap_or(f64::NAN);
    }
  };
  let mut digits = text[2..].chars();
  let Some(first) = digits.next().and_then(|c| c.to_digit(radix)) else {
    return f64::NAN;
  };
  digits
    .try_fold(f64::from(first), |n, c| {
      Some(n * f64::from(radix) + f64::from(c.to_digit(radix)?))
    })
    .unwrap_or(f64::NAN)
}

fn as_string(value: LogValue<'_>) -> String {
  match value {
    LogValue::Undefined => "undefined".into(),
    LogValue::Null => "null".into(),
    LogValue::Bool(v) => v.to_string(),
    LogValue::Number(v) => number(v),
    LogValue::BigInt(v) => v.to_string(),
    LogValue::String(s) => s.into(),
    LogValue::Symbol(name) => format!("Symbol({name})"),
    LogValue::Error(error) => {
      let mut text = String::new();
      match catch_unwind(AssertUnwindSafe(|| write!(text, "{error}"))) {
        Ok(Ok(())) => text,
        _ => "[Unformattable]".into(),
      }
    }
    LogValue::Array(items) => {
      // Array#toString joins each level independently, treating null
      // elements as empty strings. Avoid recursion on deeply nested input.
      let mut stack = vec![items.iter().enumerate()];
      let mut output = String::new();
      while let Some(array) = stack.last_mut() {
        let Some((index, item)) = array.next() else {
          stack.pop();
          continue;
        };
        if index != 0 {
          output.push(',');
        }
        match item {
          Value::Array(children) => stack.push(children.iter().enumerate()),
          Value::Null => {}
          _ => output.push_str(&as_string(item.into())),
        }
      }
      output
    }
    LogValue::Object(_) => "[object Object]".into(),
    LogValue::Host(name) => format!("[object {name}]"),
    LogValue::Getter => "[Getter]".into(),
  }
}

fn quoted(text: &str) -> String {
  // JS string lengths count UTF-16 code units. Stop on a character boundary.
  let mut remaining = MAX_STRING;
  for (offset, ch) in text.char_indices() {
    if ch.len_utf16() > remaining {
      return format!("'{}...'", &text[..offset]);
    }
    remaining -= ch.len_utf16();
  }
  format!("'{text}'")
}

struct Inspector {
  ancestors: HashSet<*const ()>,
  expanded: HashSet<*const ()>,
  arrays: HashSet<*const [Value]>,
  remaining: usize,
}

impl Inspector {
  fn new() -> Self {
    Self {
      ancestors: HashSet::new(),
      expanded: HashSet::new(),
      arrays: HashSet::new(),
      remaining: MAX_LENGTH,
    }
  }

  fn emit(&mut self, text: String) -> String {
    self.remaining = self.remaining.saturating_sub(text.encode_utf16().count());
    text
  }

  fn inspect(&mut self, value: LogValue<'_>, depth: usize) -> String {
    let text = match value {
      LogValue::Object(object) => {
        let id = std::ptr::from_ref(object).cast::<()>();
        if self.ancestors.contains(&id) {
          return self.emit("[Circular]".into());
        }
        if self.expanded.contains(&id) {
          return self.emit("[Ref]".into());
        }
        if depth >= MAX_DEPTH {
          return self.emit("[Object]".into());
        }
        // A failing property provider should only hide this object. Remove
        // it from the current path even if the provider panics mid-iteration.
        self.ancestors.insert(id);
        let rendered = catch_unwind(AssertUnwindSafe(|| {
          let fields = object.fields()?;
          self.expanded.insert(id);
          let mut entries = Vec::new();
          for (key, item) in fields {
            if entries.len() == MAX_ENTRIES || self.remaining == 0 {
              entries.push("...".into());
              break;
            }
            self.remaining = self
              .remaining
              .saturating_sub(key.encode_utf16().count() + 4);
            entries.push(format!("{key}: {}", self.inspect(item, depth + 1)));
          }
          Some(format!("{{ {} }}", entries.join(", ")))
        }));
        self.ancestors.remove(&id);
        return rendered
          .ok()
          .flatten()
          .unwrap_or_else(|| self.emit("[Uninspectable]".into()));
      }
      LogValue::Array(array) => {
        let id = std::ptr::from_ref(array);
        if self.arrays.contains(&id) {
          return self.emit("[Ref]".into());
        }
        if depth >= MAX_DEPTH {
          return self.emit("[Array]".into());
        }
        // Empty slices can share a sentinel pointer without sharing storage.
        if !array.is_empty() {
          self.arrays.insert(id);
        }
        let mut entries = Vec::new();
        for (i, item) in array.iter().enumerate() {
          if i == MAX_ENTRIES || self.remaining == 0 {
            entries.push(format!("... {} more", array.len() - i));
            break;
          }
          self.remaining = self.remaining.saturating_sub(2);
          entries.push(self.inspect(item.into(), depth + 1));
        }
        return format!("[ {} ]", entries.join(", "));
      }
      LogValue::String(s) => quoted(s),
      LogValue::BigInt(v) => format!("{v}n"),
      LogValue::Host(name) => format!("[{name}]"),
      _ => as_string(value),
    };
    self.emit(text)
  }
}

// %j expands shared siblings, unlike inspection. Limit work for cyclic or
// adversarial object graphs and keep the traversal stack off the call stack.
fn json(value: LogValue<'_>) -> Option<String> {
  enum Frame<'a> {
    Object(*const (), LogFields<'a>),
    Array(std::slice::Iter<'a, Value>),
  }
  let mut ancestors = HashSet::new();
  let mut stack = Vec::new();
  let mut output = String::new();
  let mut remaining = MAX_LENGTH;
  let mut next = Some(value);
  loop {
    if let Some(item) = next.take() {
      match item {
        LogValue::BigInt(_) => return None,
        LogValue::Number(v) if !v.is_finite() => output.push_str("null"),
        LogValue::String(s) => output.push_str(&Value::String(s.into()).to_string()),
        LogValue::Error(_) | LogValue::Host(_) => output.push_str("{}"),
        LogValue::Getter => output.push_str("\"[Getter]\""),
        LogValue::Undefined | LogValue::Symbol(_) => output.push_str("undefined"),
        LogValue::Array(values) => {
          output.push('[');
          stack.push(Frame::Array(values.iter()));
        }
        LogValue::Object(object) => {
          let id = std::ptr::from_ref(object).cast::<()>();
          if !ancestors.insert(id) {
            return None;
          }
          output.push('{');
          stack.push(Frame::Object(id, object.fields()?));
        }
        _ => output.push_str(&as_string(item)),
      }
    }
    match stack.last_mut() {
      None => return Some(output),
      Some(Frame::Array(items)) => {
        if let Some(item) = items.next() {
          if !output.ends_with('[') {
            output.push(',');
          }
          next = Some(item.into());
        } else {
          output.push(']');
          stack.pop();
        }
      }
      Some(Frame::Object(id, fields)) => {
        if let Some((name, item)) = fields.next() {
          remaining = remaining.checked_sub(1)?;
          if matches!(item, LogValue::Undefined | LogValue::Symbol(_)) {
            continue;
          }
          if !output.ends_with('{') {
            output.push(',');
          }
          output.push_str(&Value::String(name.into()).to_string());
          output.push(':');
          next = Some(item);
        } else {
          ancestors.remove(id);
          output.push('}');
          stack.pop();
        }
      }
    }
  }
}

fn substitute(value: LogValue<'_>, token: char) -> String {
  match token {
    's' => as_string(value),
    'd' => number(match value {
      LogValue::Null => 0.0,
      LogValue::Bool(v) => f64::from(v),
      LogValue::Number(v) => v,
      _ => to_number(&as_string(value)),
    }),
    'j' => catch_unwind(AssertUnwindSafe(|| json(value)))
      .ok()
      .flatten()
      .unwrap_or_else(|| "[Circular]".into()),
    _ => Inspector::new().inspect(value, 0),
  }
}

pub(super) fn format(args: &[LogValue<'_>]) -> String {
  let Some((&first, rest)) = args.split_first() else {
    return String::new();
  };
  let mut args = rest.iter().copied();
  let mut message = String::new();
  if let LogValue::String(template) = first {
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
      if c == '%' {
        match chars.peek().copied() {
          Some('%') => {
            chars.next();
            message.push('%');
            continue;
          }
          Some(token @ ('s' | 'd' | 'o' | 'O' | 'j')) => {
            if let Some(value) = args.next() {
              chars.next();
              message.push_str(&substitute(value, token));
              continue;
            }
          }
          _ => {}
        }
      }
      message.push(c);
    }
  } else {
    message = substitute(first, 'o');
  }
  for extra in args {
    message.push(' ');
    if let LogValue::String(text) = extra {
      message.push_str(text);
    } else {
      message.push_str(&substitute(extra, 'o'));
    }
  }
  message
}
