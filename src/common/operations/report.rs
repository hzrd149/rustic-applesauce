use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportEventTarget {
  pub id: String,
  pub pubkey: String,
}

impl From<&Event> for ReportEventTarget {
  fn from(event: &Event) -> Self {
    Self {
      id: event.id.clone(),
      pubkey: event.pubkey.clone(),
    }
  }
}
impl From<EventPointer> for ReportEventTarget {
  fn from(pointer: EventPointer) -> Self {
    Self {
      id: pointer.id,
      pubkey: pointer.author.unwrap_or_default(),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReportTarget {
  User(String),
  Event(ReportEventTarget),
}
impl From<&str> for ReportTarget {
  fn from(value: &str) -> Self {
    Self::User(value.into())
  }
}
impl From<String> for ReportTarget {
  fn from(value: String) -> Self {
    Self::User(value)
  }
}
impl From<&Event> for ReportTarget {
  fn from(event: &Event) -> Self {
    Self::Event(event.into())
  }
}
impl From<EventPointer> for ReportTarget {
  fn from(pointer: EventPointer) -> Self {
    Self::Event(pointer.into())
  }
}
impl From<ReportEventTarget> for ReportTarget {
  fn from(target: ReportEventTarget) -> Self {
    Self::Event(target)
  }
}

fn check(id: &str, reason: Option<&str>) -> Outcome {
  if !common::is_report_identifier(id) {
    return Err(FactoryError::Invalid(
      "Expected a 32-byte lowercase hex report target",
    ));
  }
  if !matches!(
    reason,
    None
      | Some("nudity" | "malware" | "profanity" | "illegal" | "spam" | "impersonation" | "other")
  ) {
    return Err(FactoryError::Invalid("Invalid report reason"));
  }
  Ok(())
}

fn context(tags: &mut Tags, name: &str, value: &str, reason: Option<&str>) {
  if reason.is_none() && tags.iter().any(|t| matches(t, name, value)) {
    return;
  }
  remove(tags, name, value);
  let mut tag = pair(name, value);
  tag.extend(reason.map(str::to_owned));
  tags.push(tag);
}

pub fn add_report_user(draft: &mut Draft, pubkey: &str, reason: &str) -> Outcome {
  check(pubkey, Some(reason))?;
  context(&mut draft.tags, "p", pubkey, Some(reason));
  Ok(())
}

pub fn add_report_event(draft: &mut Draft, event: &ReportEventTarget, reason: &str) -> Outcome {
  check(&event.id, Some(reason))?;
  check(&event.pubkey, None)?;
  context(&mut draft.tags, "p", &event.pubkey, None);
  context(&mut draft.tags, "e", &event.id, Some(reason));
  Ok(())
}

pub fn add_report_blob(
  draft: &mut Draft,
  hash: &str,
  event: &ReportEventTarget,
  reason: &str,
) -> Outcome {
  check(hash, Some(reason))?;
  check(&event.id, None)?;
  check(&event.pubkey, None)?;
  context(&mut draft.tags, "p", &event.pubkey, None);
  context(&mut draft.tags, "e", &event.id, None);
  context(&mut draft.tags, "x", hash, Some(reason));
  Ok(())
}

pub fn remove_report_target(draft: &mut Draft, target: common::ReportTargetType, value: &str) {
  let tag = match target {
    common::ReportTargetType::User => "p",
    common::ReportTargetType::Event => "e",
    common::ReportTargetType::Blob => "x",
  };
  remove(&mut draft.tags, tag, value);
}

pub fn add_report_server(draft: &mut Draft, server: &str) -> Outcome {
  if !matches!(url::Url::parse(server)?.scheme(), "http" | "https") {
    return Err(FactoryError::Invalid("Expected an HTTP media URL"));
  }
  if !draft.tags.iter().any(|t| matches(t, "server", server)) {
    draft.tags.push(pair("server", server));
  }
  Ok(())
}

pub fn remove_report_server(draft: &mut Draft, server: &str) {
  remove(&mut draft.tags, "server", server);
}
