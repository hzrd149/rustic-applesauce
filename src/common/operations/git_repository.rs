use super::*;
pub use hashtags::{
  add_hashtag as add_git_repository_hashtag, remove_hashtag as remove_git_repository_hashtag,
  set_hashtags as set_git_repository_hashtags,
};

setters!(set_git_repository_identifier:&str=>"d");
pub fn set_git_repository_name(draft: &mut Draft, name: Option<&str>) {
  optional(draft, "name", name);
}
pub fn set_git_repository_description(draft: &mut Draft, value: Option<&str>) {
  optional(draft, "description", value);
}

fn replace_list(draft: &mut Draft, name: &str, values: &[String]) {
  clear(&mut draft.tags, name);
  if !values.is_empty() {
    let mut tag = vec![name.to_owned()];
    tag.extend_from_slice(values);
    draft.tags.push(tag);
  }
}

fn update_list(draft: &mut Draft, name: &str, value: &str, add: bool) {
  let mut values = draft
    .tags
    .iter()
    .filter(|t| named(t, name))
    .flat_map(|tag| tag.iter().skip(1))
    .cloned()
    .collect::<Vec<_>>();
  if add {
    if !values.iter().any(|v| v == value) {
      values.push(value.into());
    }
  } else {
    values.retain(|v| v != value);
  }
  replace_list(draft, name, &values);
}

macro_rules! flat_lists {
  ($($name:literal,$set:ident,$add:ident,$remove:ident;)+) => {
    $(
      pub fn $set(draft:&mut Draft,values:&[String]){replace_list(draft,$name,values);}
      pub fn $add(draft:&mut Draft,value:&str){update_list(draft,$name,value,true);}
      pub fn $remove(draft:&mut Draft,value:&str){update_list(draft,$name,value,false);}
    )+
  };
}
flat_lists! {
  "web",set_git_repository_web_urls,add_git_repository_web_url,remove_git_repository_web_url;
  "clone",set_git_repository_clone_urls,add_git_repository_clone_url,remove_git_repository_clone_url;
  "maintainers",set_git_repository_maintainers,add_git_repository_maintainer,remove_git_repository_maintainer;
}

pub fn set_git_repository_relays(draft: &mut Draft, values: &[String]) -> Outcome {
  let urls = values
    .iter()
    .map(|s| core::serialize_url(s))
    .collect::<Result<Vec<_>, _>>()?;
  replace_list(draft, "relays", &urls);
  Ok(())
}
pub fn add_git_repository_relay(draft: &mut Draft, value: &str) -> Outcome {
  update_list(draft, "relays", &core::serialize_url(value)?, true);
  Ok(())
}
pub fn remove_git_repository_relay(draft: &mut Draft, value: &str) -> Outcome {
  update_list(draft, "relays", &core::serialize_url(value)?, false);
  Ok(())
}

pub fn set_git_repository_earliest_unique_commit(draft: &mut Draft, commit: Option<&str>) {
  draft
    .tags
    .retain(|t| !named(t, "r") || field(t, 2) != "euc");
  if let Some(commit) = commit {
    draft
      .tags
      .push(vec!["r".into(), commit.into(), "euc".into()]);
  }
}

pub fn set_git_repository_upstream(
  draft: &mut Draft,
  upstream: Option<&AddressPointer>,
) -> Outcome {
  if let Some(pointer) = upstream {
    if pointer.kind != common::GIT_REPOSITORY_KIND {
      return Err(FactoryError::Invalid(
        "Upstream pointer must reference a Git repository",
      ));
    }
    if pointer.identifier.is_empty() {
      return Err(FactoryError::Invalid(
        "Upstream pointer must include an identifier",
      ));
    }
    let mut tag = pair("u", core::get_replaceable_address_from_pointer(pointer));
    tag.extend(relay_hint(&pointer.relays));
    clear(&mut draft.tags, "u");
    draft.tags.push(tag);
  } else {
    clear(&mut draft.tags, "u");
  }
  Ok(())
}
