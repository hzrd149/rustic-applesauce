use std::fmt::Display;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::{
  Filter,
  relay::{AuthRequirement, ClientMessage},
};
use indexmap::IndexSet;
use serde_json::Value;

pub const AUTH_LOG_TEXT_LIMIT: usize = 256;
pub const AUTH_LOG_ID_LENGTH: usize = 8;
pub const AUTH_LOG_KINDS_LIMIT: usize = 20;

pub fn describe_auth_requirement(requirement: &AuthRequirement) -> String {
  match requirement {
    AuthRequirement::Pubkeys(keys) => keys.join(","),
    _ => "any authenticated pubkey".to_owned(),
  }
}

pub fn truncate_display_for_log(value: Option<&dyn Display>, limit: usize) -> String {
  let Some(value) = value else {
    return String::new();
  };
  let text = catch_unwind(AssertUnwindSafe(|| {
    let mut text = String::new();
    std::fmt::write(&mut text, format_args!("{value}")).ok()?;
    Some(text)
  }))
  .ok()
  .flatten()
  .unwrap_or_else(|| "(unstringifiable value)".to_owned());
  truncate_for_log(&text, limit)
}

pub fn truncate_for_log(value: &str, limit: usize) -> String {
  // Count UTF-16 units as in JavaScript. Retain only the displayed prefix,
  // even when an entire relay frame consists of escaped characters.
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut output = Vec::new();
  let mut length = 0;
  for unit in value.encode_utf16() {
    let escaped: &[u16] = match unit {
      0x25 => &[unit, unit],
      0..=0x1f | 0x7f => &[
        b'\\' as u16,
        b'x' as u16,
        HEX[unit as usize >> 4] as u16,
        HEX[unit as usize & 15] as u16,
      ],
      _ => &[unit],
    };
    length += escaped.len();
    if output.len() < limit {
      output.extend(escaped.iter().take(limit - output.len()).copied());
    }
  }
  let trimmed = String::from_utf16_lossy(&output);
  if length <= limit {
    return trimmed;
  }
  format!("{trimmed}…(+{} more chars)", length - limit)
}

pub fn short_id(id: &str, length: usize) -> String {
  String::from_utf16_lossy(&id.encode_utf16().take(length).collect::<Vec<_>>())
}

fn kinds(items: &[u64]) -> String {
  let values = items
    .iter()
    .take(AUTH_LOG_KINDS_LIMIT)
    .map(u64::to_string)
    .collect::<Vec<_>>()
    .join(",");
  if items.len() > AUTH_LOG_KINDS_LIMIT {
    format!("[{values},+{} more]", items.len() - AUTH_LOG_KINDS_LIMIT)
  } else {
    format!("[{values}]")
  }
}

pub fn summarize_filter(filter: &Filter) -> String {
  let mut parts = Vec::new();
  if let Some(values) = &filter.kinds {
    parts.push(format!("kinds={}", kinds(values)));
  }
  if let Some(ids) = &filter.ids {
    parts.push(format!("ids={}", ids.len()));
  }
  if let Some(authors) = &filter.authors {
    parts.push(format!("authors={}", authors.len()));
  }
  let mut tags = filter.tags.iter().collect::<Vec<_>>();
  tags.sort_unstable_by_key(|(key, _)| *key);
  for (key, values) in tags {
    parts.push(format!(
      "{}={}",
      truncate_for_log(key, AUTH_LOG_TEXT_LIMIT),
      values.len()
    ));
  }
  if let Some(since) = filter.since {
    parts.push(format!("since={since}"));
  }
  if let Some(until) = filter.until {
    parts.push(format!("until={until}"));
  }
  if let Some(limit) = filter.limit {
    parts.push(format!("limit={limit}"));
  }
  if let Some(query) = &filter.search {
    parts.push(format!("search={}chars", query.encode_utf16().count()));
  }
  if filter.order.is_some() {
    parts.push("order=1".into());
  }
  if parts.is_empty() {
    "(empty filter)".to_owned()
  } else {
    parts.join(" ")
  }
}

pub fn summarize_filters(filters: &[Filter]) -> String {
  match filters {
    [] => "(no filters)".to_owned(),
    [one] => summarize_filter(one),
    many => {
      let unique: IndexSet<u64> = many
        .iter()
        .flat_map(|f| f.kinds.iter().flatten().copied())
        .collect();
      let count = format!("{} filters", many.len());
      if unique.is_empty() {
        count
      } else {
        format!(
          "{count} kinds={}",
          kinds(&unique.into_iter().collect::<Vec<_>>())
        )
      }
    }
  }
}

pub fn describe_wire_request(request: &ClientMessage) -> String {
  let short =
    |value: &str| truncate_for_log(&short_id(value, AUTH_LOG_ID_LENGTH), AUTH_LOG_TEXT_LIMIT);
  match request {
    ClientMessage::Count { id, filters } => {
      format!("COUNT {} {}", short(id), summarize_filters(filters))
    }
    ClientMessage::Req { id, filters } => {
      format!("REQ {} {}", short(id), summarize_filters(filters))
    }
    ClientMessage::Event(event) => format!("EVENT {} kind={}", short(&event.id), event.kind),
    ClientMessage::NegOpen { id, filter, .. } => {
      format!("NEG-OPEN {} {}", short(id), summarize_filter(filter))
    }
    ClientMessage::Custom(fields) => {
      let verb = fields.first().and_then(Value::as_str).unwrap_or("unknown");
      if let ("REQ" | "COUNT", [_, Value::String(id), raw_filters @ ..]) = (verb, fields.as_slice())
      {
        // A custom frame can bypass the typed filter decoder. Log a malformed
        // kinds field as an empty list without changing the transmitted data.
        let filters = raw_filters
          .iter()
          .cloned()
          .map(|mut filter| {
            if let Some(values) = filter.get_mut("kinds")
              && !values.is_array()
            {
              *values = Value::Array(Vec::new());
            }
            serde_json::from_value(filter).unwrap_or_default()
          })
          .collect::<Vec<Filter>>();
        format!("{verb} {} {}", short(id), summarize_filters(&filters))
      } else {
        format!("UNKNOWN({})", truncate_for_log(verb, AUTH_LOG_TEXT_LIMIT))
      }
    }
    _ => "UNKNOWN(unknown)".to_owned(),
  }
}
