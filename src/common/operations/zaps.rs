use super::*;

pub mod zap {
  use super::*;
  setters!(set_bolt11:&str=>"bolt11",set_preimage:&str=>"preimage");

  fn copied(tag: &[String]) -> bool {
    matches!(field(tag, 0), "p" | "e" | "a" | "k" | "amount")
  }

  pub fn set_request(draft: &mut Draft, request: &Event) -> Outcome {
    if !common::is_valid_zap_request(request) {
      return Err(FactoryError::Invalid("Invalid zap request event"));
    }
    let encoded =
      serde_json::to_string(request).expect("An event contains only JSON strings and integers");
    set(draft, "description", encoded);
    set(draft, "P", &request.pubkey);
    draft.tags.retain(|tag| !copied(tag));
    draft
      .tags
      .extend(request.tags.iter().filter(|tag| copied(tag)).cloned());
    Ok(())
  }
}

pub mod zap_request {
  use super::*;
  use crate::factory::operations::tag;

  setters!(set_amount:u64=>"amount",set_lnurl:&str=>"lnurl");
  pub fn set_relays(draft: &mut Draft, relays: &[String]) {
    let mut tag = vec!["relays".to_owned()];
    tag.extend_from_slice(relays);
    singleton(&mut draft.tags, tag);
  }
  pub fn set_event_target(draft: &mut Draft, event: &Event, hint: Option<&str>) {
    set(draft, "k", event.kind);
    tag::add_event_pointer_tag(
      &mut draft.tags,
      &core::get_event_pointer_for_event(event, vec![]),
      hint,
      true,
    );
    if let Some(address) = core::get_address_pointer_for_event(event, vec![]) {
      tag::add_address_pointer_tag(&mut draft.tags, &address, hint, true);
    }
    set_profile_target(draft, &event.pubkey.as_str().into(), hint);
  }
  pub fn set_profile_target(draft: &mut Draft, pointer: &ProfilePointer, hint: Option<&str>) {
    tag::add_profile_pointer_tag(&mut draft.tags, pointer, hint, true);
  }
}

pub mod zap_goal {
  use super::*;
  setters!(set_amount:u64=>"amount",set_closed_at:u64=>"closed_at",set_image:&str=>"image",set_summary:&str=>"summary");

  pub fn set_relays(draft: &mut Draft, relays: &[String]) {
    replace_pairs(&mut draft.tags, "relays", relays);
  }
  pub fn set_beneficiaries(draft: &mut Draft, beneficiaries: &[zap_split::ZapSplit]) {
    zap_split::set_zap_split_tags(draft, beneficiaries);
  }
  pub fn set_goal_tag(draft: &mut Draft, goal_id: &str, relay: Option<&str>) {
    let mut tag = pair("goal", goal_id);
    tag.extend(relay.filter(|s| !s.is_empty()).map(str::to_owned));
    singleton(&mut draft.tags, tag);
  }
}
