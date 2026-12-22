use super::*;

fn pointer_tag(name: &str, pointer: &AddressPointer) -> Tag {
  let mut tag = pair(name, core::get_replaceable_address_from_pointer(pointer));
  tag.extend(relay_hint(&pointer.relays));
  tag
}

macro_rules! repeatable {
  ($($add:ident, $delete:ident => $name:literal;)+) => {
    $(
      pub fn $add(draft: &mut Draft, value: &str) {
        include(&mut draft.tags, pair($name, value));
      }
      pub fn $delete(draft: &mut Draft, value: &str) {
        remove(&mut draft.tags, $name, value);
      }
    )+
  }
}

pub mod nsite {
  use super::*;
  use std::collections::HashSet;

  fn replace(draft: &mut Draft, name: &str, tag: Option<Tag>) {
    clear(&mut draft.tags, name);
    draft.tags.extend(tag);
  }

  pub fn set_nsite_identifier(draft: &mut Draft, identifier: &str) -> Outcome {
    if !common::is_valid_nsite_identifier(identifier) {
      return Err(FactoryError::Invalid("Invalid nsite identifier"));
    }
    if draft.kind != common::NSITE_KIND {
      return Err(FactoryError::Invalid("Only named nsites have identifiers"));
    }
    replace(draft, "d", Some(pair("d", identifier)));
    Ok(())
  }

  pub fn set_nsite_title(draft: &mut Draft, title: Option<&str>) {
    replace(draft, "title", title.map(|value| pair("title", value)));
  }

  pub fn set_nsite_description(draft: &mut Draft, description: Option<&str>) {
    replace(
      draft,
      "description",
      description.map(|value| pair("description", value)),
    );
  }

  pub fn set_nsite_source(draft: &mut Draft, source: Option<&str>) {
    replace(draft, "source", source.map(|value| pair("source", value)));
  }

  repeatable! {add_nsite_server,remove_nsite_server=>"server";}

  fn app_tag(input: &Address) -> Outcome<Tag> {
    let pointer = input.pointer()?;
    if !common::is_sha256(&pointer.pubkey) || !core::is_addressable_kind(pointer.kind) {
      return Err(FactoryError::Invalid("Invalid app descriptor address"));
    }
    Ok(pointer_tag("app", &pointer))
  }

  pub fn add_nsite_app(draft: &mut Draft, input: &Address) -> Outcome {
    include(&mut draft.tags, app_tag(input)?);
    Ok(())
  }

  pub fn remove_nsite_app(draft: &mut Draft, input: &Address) -> Outcome {
    remove(&mut draft.tags, "app", &app_tag(input)?[1]);
    Ok(())
  }

  fn lineage(draft: &mut Draft, name: &str, input: Option<&Address>) -> Outcome {
    let tag = if let Some(input) = input {
      let pointer = input.pointer()?;
      if !common::is_nsite_address_pointer(&pointer) {
        return Err(FactoryError::Invalid("Invalid nsite address"));
      }
      Some(pointer_tag(name, &pointer))
    } else {
      None
    };
    replace(draft, name, tag);
    Ok(())
  }

  pub fn set_nsite_parent(draft: &mut Draft, input: Option<&Address>) -> Outcome {
    lineage(draft, "a", input)
  }
  pub fn set_nsite_root(draft: &mut Draft, input: Option<&Address>) -> Outcome {
    lineage(draft, "A", input)
  }

  fn aggregate_tag(hash: String) -> Tag {
    vec!["x".into(), hash, "aggregate".into()]
  }

  pub fn set_nsite_aggregate_hash(draft: &mut Draft, hash: Option<&str>) -> Outcome {
    if hash.is_some_and(|s| !common::is_sha256(s)) {
      return Err(FactoryError::Invalid("Invalid nsite aggregate hash"));
    }
    replace(draft, "x", hash.map(|value| aggregate_tag(value.into())));
    Ok(())
  }

  pub fn update_nsite_aggregate_hash(draft: &mut Draft) {
    let hash = common::compute_nsite_aggregate_hash(&draft.tags);
    replace(draft, "x", Some(aggregate_tag(hash)));
  }

  fn check_file(path: &str, hash: &str) -> Outcome {
    if !common::is_valid_nsite_path(path) || !common::is_sha256(hash) {
      return Err(FactoryError::Invalid("Invalid nsite file path or hash"));
    }
    Ok(())
  }

  pub(crate) fn initialize_files(draft: &mut Draft, files: &[common::NsiteFile]) -> Outcome {
    if files.is_empty() {
      return Err(FactoryError::Invalid(
        "An nsite must include at least one file",
      ));
    }
    for file in files {
      check_file(&file.path, &file.sha256)?;
    }
    // A chain of .file calls leaves the last entry for each path, in last-write order.
    // Compute the aggregate once when building a manifest from scratch.
    let mut seen = HashSet::new();
    let start = draft.tags.len();
    for file in files.iter().rev() {
      if seen.insert(file.path.as_str()) {
        draft
          .tags
          .push(vec!["path".into(), file.path.clone(), file.sha256.clone()]);
      }
    }
    draft.tags[start..].reverse();
    update_nsite_aggregate_hash(draft);
    Ok(())
  }

  pub fn set_nsite_file(draft: &mut Draft, path: &str, hash: &str) -> Outcome {
    check_file(path, hash)?;
    remove(&mut draft.tags, "path", path);
    draft
      .tags
      .push(vec!["path".into(), path.into(), hash.into()]);
    update_nsite_aggregate_hash(draft);
    Ok(())
  }

  pub fn remove_nsite_file(draft: &mut Draft, path: &str) {
    remove(&mut draft.tags, "path", path);
    update_nsite_aggregate_hash(draft);
  }
}

pub mod napplet {
  use super::*;

  setters!(set_napplet_identifier:&str=>"d");

  pub fn set_napplet_artifact_hash(draft: &mut Draft, hash: &str) -> Outcome {
    if !common::is_sha256(hash) {
      return Err(FactoryError::Invalid(
        "Napplet artifact hash must be a lowercase hex sha256",
      ));
    }
    let mut found = false;
    draft
      .tags
      .retain(|tag| !named(tag, "x") || !std::mem::replace(&mut found, true));
    set(draft, "x", hash);
    Ok(())
  }

  pub fn set_napplet_description(draft: &mut Draft, description: &str) {
    draft.content = description.into();
  }

  pub fn set_napplet_title(draft: &mut Draft, title: Option<&str>) {
    optional(draft, "title", title);
  }

  pub fn set_napplet_source(draft: &mut Draft, source: Option<&str>) {
    optional(draft, "source", source);
  }

  repeatable! {
    add_napplet_archetype,remove_napplet_archetype=>"z";
    add_napplet_required_domain,remove_napplet_required_domain=>"R";
    add_napplet_optional_domain,remove_napplet_optional_domain=>"O";
    add_napplet_server,remove_napplet_server=>"server";
  }

  pub fn add_napplet_intent(draft: &mut Draft, intent: &str, params: &[String]) {
    let mut tag = pair("i", intent);
    tag.extend_from_slice(params);
    include(&mut draft.tags, tag);
  }

  pub fn remove_napplet_intent(draft: &mut Draft, intent: &str) {
    remove(&mut draft.tags, "i", intent);
  }

  pub fn set_napplet_icon(
    draft: &mut Draft,
    hash: Option<&str>,
    mime_type: Option<&str>,
  ) -> Outcome {
    if let Some(hash) = hash {
      if !common::is_sha256(hash) {
        return Err(FactoryError::Invalid(
          "Napplet icon hash must be a lowercase hex sha256",
        ));
      }
      let mime_type = mime_type
        .filter(|s| common::is_napplet_icon_type(s))
        .ok_or(FactoryError::Invalid("Unsupported napplet icon type"))?;
      singleton(
        &mut draft.tags,
        vec!["icon".into(), hash.into(), mime_type.into()],
      );
    } else {
      clear(&mut draft.tags, "icon");
    }
    Ok(())
  }

  fn lineage(draft: &mut Draft, name: &str, input: Option<&Address>) -> Outcome {
    if let Some(input) = input {
      singleton(&mut draft.tags, pointer_tag(name, &input.pointer()?));
    } else {
      clear(&mut draft.tags, name);
    }
    Ok(())
  }

  pub fn set_napplet_parent(draft: &mut Draft, input: Option<&Address>) -> Outcome {
    lineage(draft, "a", input)
  }
  pub fn set_napplet_root(draft: &mut Draft, input: Option<&Address>) -> Outcome {
    lineage(draft, "A", input)
  }
}
