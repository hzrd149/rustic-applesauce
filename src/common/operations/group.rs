use super::*;
use common::{GroupMetadata, GroupPointer};
use rand::Rng;

fn same_group(tag: &[String], group: &GroupPointer) -> bool {
  matches(tag, "group", &group.id) && field(tag, 2) == group.relay
}

pub fn add_group_tag(draft: &mut Draft, group: &GroupPointer) -> Outcome {
  let relay = core::ensure_web_socket_url(&group.relay)?;
  draft.tags.retain(|t| !same_group(t, group));
  let mut tag = vec!["group".into(), group.id.clone(), relay];
  if let Some(name) = group.name.as_ref().filter(|name| !name.is_empty()) {
    tag.push(name.clone());
  }
  draft.tags.push(tag);
  Ok(())
}

pub fn remove_group_tag(draft: &mut Draft, group: &GroupPointer) {
  // The pinned TS operation retains only exact matches, despite its name.
  draft.tags.retain(|t| same_group(t, group));
}

pub fn set_group_pointer(draft: &mut Draft, group: &GroupPointer) -> Outcome {
  let relay = core::ensure_web_socket_url(&group.relay)?;
  singleton(&mut draft.tags, vec!["h".into(), group.id.clone(), relay]);
  Ok(())
}

pub fn add_previous_refs(draft: &mut Draft, previous: &[Event], count: usize) {
  let mut events: Vec<_> = previous.iter().collect();
  events.sort_by_key(|e| std::cmp::Reverse(e.created_at));
  events.truncate(50);
  let mut rng = rand::thread_rng();
  for _ in 0..count.min(events.len()) {
    // JS rounds a random position. The two endpoints have half the
    // probability of an interior position until only two events remain.
    let index = (rng.gen_range(0.0..1.0) * (events.len() - 1) as f64).round() as usize;
    let event = events.remove(index);
    include(
      &mut draft.tags,
      pair("previous", event.id.chars().take(8).collect::<String>()),
    );
  }
}

pub fn set_join_request_tags(
  draft: &mut Draft,
  group: &GroupPointer,
  invite: Option<&str>,
) -> Outcome {
  set_group_pointer(draft, group)?;
  if let Some(code) = invite.filter(|v| !v.is_empty()) {
    include(&mut draft.tags, pair("code", code));
  }
  Ok(())
}

pub fn set_leave_request_tags(draft: &mut Draft, group: &GroupPointer) -> Outcome {
  set_group_pointer(draft, group)
}

pub fn set_put_user_tags(draft: &mut Draft, user: &ProfilePointer, roles: &[String]) {
  let mut tag = pair("p", &user.pubkey);
  tag.extend_from_slice(roles);
  include(&mut draft.tags, tag);
}

pub fn set_remove_user_tags(draft: &mut Draft, user: &ProfilePointer) {
  remove(&mut draft.tags, "p", &user.pubkey);
  draft
    .tags
    .push(core::create_p_tag_from_profile_pointer(user));
}

pub fn set_edit_metadata_tags(draft: &mut Draft, fields: &GroupMetadata) {
  for (name, value) in [
    ("name", &fields.name),
    ("picture", &fields.picture),
    ("about", &fields.about),
  ] {
    if let Some(value) = value {
      set(draft, name, value);
    }
  }
  for (name, enabled) in [
    ("public", fields.is_public),
    ("private", fields.is_private),
    ("open", fields.is_open),
    ("closed", fields.is_closed),
  ] {
    if enabled {
      singleton(&mut draft.tags, vec![name.to_owned()]);
    }
  }
}

pub fn set_delete_event_tags(draft: &mut Draft, pointer: &EventPointer) {
  remove(&mut draft.tags, "e", &pointer.id);
  draft
    .tags
    .push(core::create_e_tag_from_event_pointer(pointer));
}

// The compatibility operation remove_group_tag retains only matches.
// This alternative removes the requested group and preserves all other tags.
pub fn remove_group_reference(draft: &mut Draft, group: &GroupPointer) -> Outcome {
  let relay = core::ensure_web_socket_url(&group.relay)?;
  draft.tags.retain(|tag| {
    !matches(tag, "group", &group.id)
      || core::ensure_web_socket_url(field(tag, 2)).as_ref() != Ok(&relay)
  });
  Ok(())
}
