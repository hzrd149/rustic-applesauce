use crate::Event;

mod apps;
mod assertions;
mod cache;
mod calendar;
mod discovery;
mod encrypted_file;
mod gift_wrap;
mod git;
mod groups;
mod kinds;
mod lightning;
mod lists;
mod media;
mod messages;
mod napplet;
mod nsite;
mod persistence;
mod reports;
mod social;
mod threads;
mod web_token;
mod zaps;

pub use apps::*;
pub use assertions::*;
pub use cache::*;
pub use calendar::*;
pub use discovery::*;
pub use encrypted_file::*;
pub use gift_wrap::*;
pub use git::*;
pub use groups::*;
pub use kinds::*;
pub use lightning::*;
pub use lists::*;
pub use media::*;
pub use messages::*;
pub use napplet::*;
pub use nsite::*;
pub use persistence::*;
pub use reports::*;
pub use social::*;
pub use threads::*;
pub use web_token::*;
pub use zaps::*;

fn named<'a>(
  tags: &'a [Vec<String>],
  name: &'a str,
) -> impl DoubleEndedIterator<Item = &'a [String]> {
  tags
    .iter()
    .map(Vec::as_slice)
    .filter(move |tag| tag.first().is_some_and(|s| s == name))
}

fn first<'a>(tags: &'a [Vec<String>], name: &str) -> Option<&'a [String]> {
  tags
    .iter()
    .find(|t| t.first().is_some_and(|s| s == name))
    .map(Vec::as_slice)
}

fn part(tag: &[String], index: usize) -> Option<&str> {
  tag.get(index).map(String::as_str).filter(|s| !s.is_empty())
}

fn value<'a>(event: &'a Event, name: &str) -> Option<&'a str> {
  first(&event.tags, name)?.get(1).map(String::as_str)
}

fn text<'a>(event: &'a Event, name: &str) -> Option<&'a str> {
  value(event, name).filter(|s| !s.is_empty())
}

fn values(event: &Event, name: &str) -> Vec<String> {
  named(&event.tags, name)
    .filter_map(|tag| part(tag, 1).map(str::to_owned))
    .collect()
}

// The helpers that use JS parseInt accept a numeric prefix, unlike Number().
fn decimal(input: &str) -> Option<u64> {
  let trimmed = input.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
  let number = trimmed.strip_prefix('+').unwrap_or(trimmed);
  let end = number.bytes().take_while(u8::is_ascii_digit).count();
  number[..end].parse().ok()
}

#[test]
fn decimal_prefix_accepts_one_sign_and_js_leading_whitespace() {
  assert_eq!(decimal("\u{feff} +50000msat"), Some(50000));
  assert_eq!(decimal("++50000"), None);
  assert_eq!(decimal("-1"), None);
}

#[test]
fn json_helpers_omit_absent_properties_and_preserve_required_collections() {
  use serde_json::{json, to_value};
  assert_eq!(to_value(ThreadReferences::default()).unwrap(), json!({}));
  assert_eq!(
    to_value(CommentPointer::Event(CommentEventPointer {
      id: "note".into(),
      kind: 1,
      pubkey: None,
      relay: None,
    }))
    .unwrap(),
    json!({"type":"event", "id":"note", "kind":1})
  );
  let member: GroupPutUserInfo =
    serde_json::from_value(json!({"groupId":"room","pubkey":"p"})).unwrap();
  assert_eq!(
    to_value(member).unwrap(),
    json!({"groupId":"room","pubkey":"p"})
  );
  assert_eq!(
    to_value(GroupMetadata::default()).unwrap(),
    json!({"id":"","isPublic":false,"isPrivate":false,"isOpen":false,"isClosed":false})
  );
  assert_eq!(
    to_value(NostrWebTokenClaims::default()).unwrap(),
    json!({"issuer":"","subject":"","audiences":[],"issuedAt":0,"claims":{}})
  );
  assert_eq!(
    to_value(ParsedInvoice::default()).unwrap(),
    json!({"paymentRequest":"","description":"","amount":0,"timestamp":0,"expiry":0})
  );
  let note = event(1, &[]);
  assert_eq!(
    to_value(GitPullRequestState {
      event: note.clone(),
      tip_commit: "latest".into(),
      clone_urls: vec![],
      merge_base: None,
    })
    .unwrap(),
    json!({"event":note,"tipCommit":"latest","cloneUrls":[]})
  );
  assert_eq!(
    to_value(Reported::User(ReportedUser {
      event: note.clone(),
      pubkey: "p".into(),
      reason: None,
      comment: None,
    }))
    .unwrap(),
    json!({"type":"user","event":note,"pubkey":"p"})
  );
}

#[cfg(test)]
fn event(kind: u64, tags: &[&[&str]]) -> Event {
  Event {
    kind,
    created_at: 1700000000,
    id: "a".repeat(64),
    pubkey: "b".repeat(64),
    content: String::new(),
    sig: String::new(),
    tags: tags
      .iter()
      .map(|t| t.iter().map(|s| s.to_string()).collect())
      .collect(),
  }
}
