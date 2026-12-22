use super::{AddressPointer, EventPointer, ProfilePointer, get_replaceable_address_from_pointer};

pub type Tag = Vec<String>;
pub type Tags = Vec<Tag>;

pub trait AsTags {
  fn as_tags(&self) -> &[Tag];
}

impl AsTags for [Tag] {
  fn as_tags(&self) -> &[Tag] {
    self
  }
}

impl<const N: usize> AsTags for [Tag; N] {
  fn as_tags(&self) -> &[Tag] {
    self
  }
}

impl AsTags for Tags {
  fn as_tags(&self) -> &[Tag] {
    self
  }
}

impl<T: AsTags + ?Sized> AsTags for &T {
  fn as_tags(&self) -> &[Tag] {
    (**self).as_tags()
  }
}

impl<T: AsTags + ?Sized> AsTags for &mut T {
  fn as_tags(&self) -> &[Tag] {
    (**self).as_tags()
  }
}

impl<T: AsTags + ?Sized> AsTags for std::sync::Arc<T> {
  fn as_tags(&self) -> &[Tag] {
    (**self).as_tags()
  }
}

macro_rules! event_tags {
  ($ty:ty, $($field:ident).+) => {
    impl AsTags for $ty {
      fn as_tags(&self) -> &[Tag] {
        &self.$($field).+
      }
    }
  };
}

event_tags!(crate::Event, tags);
event_tags!(super::EventTemplate, tags);
event_tags!(super::UnsignedEvent, template.tags);
event_tags!(super::Rumor, template.tags);
event_tags!(super::CachedEvent, tags);
event_tags!(super::VerifiedEvent, tags);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Nip10TagMarker {
  Root,
  Reply,
  Mention,
  #[default]
  #[serde(rename = "")]
  Empty,
}

impl AsRef<str> for Nip10TagMarker {
  fn as_ref(&self) -> &str {
    match self {
      Self::Root => "root",
      Self::Reply => "reply",
      Self::Mention => "mention",
      Self::Empty => "",
    }
  }
}

pub fn is_name_value_tag(tag: &[String], name: Option<&str>) -> bool {
  tag.len() >= 2 && name.is_none_or(|n| n.is_empty() || n == tag[0])
}

pub fn is_e_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("e"))
}
pub fn is_p_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("p"))
}
pub fn is_r_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("r"))
}
pub fn is_d_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("d"))
}
pub fn is_a_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("a"))
}
pub fn is_t_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("t"))
}
pub fn is_q_tag(tag: &[String]) -> bool {
  is_name_value_tag(tag, Some("q"))
}

pub fn process_tags<'a, T>(
  tags: &'a [Tag],
  mut process: impl FnMut(&'a [String]) -> Option<T>,
) -> Vec<T> {
  tags.iter().filter_map(|t| process(t)).collect()
}

pub fn fill_and_trim_tag(tag: &[Option<&str>], min_length: usize) -> Tag {
  let mut values: Tag = tag.iter().map(|s| s.unwrap_or_default().into()).collect();
  trim(&mut values, min_length);
  values
}

fn trim(values: &mut Tag, min_length: usize) {
  while values.len() > min_length && values.last().is_some_and(String::is_empty) {
    values.pop();
  }
}

fn ensure(tags: &[Tag], tag: Tag, replace: bool, matches: impl Fn(&Tag, &Tag) -> bool) -> Tags {
  let mut result = tags.to_vec();
  if let Some(current) = result.iter_mut().find(|t| matches(t, &tag)) {
    if replace {
      *current = tag;
    }
  } else {
    result.push(tag);
  }
  result
}

pub fn ensure_singleton_tag(tags: &[Tag], tag: Tag, replace: bool) -> Tags {
  ensure(tags, tag, replace, |t, tag| t.first() == tag.first())
}

pub fn ensure_named_value_tag(tags: &[Tag], tag: Tag, replace: bool) -> Tags {
  ensure_named_value_tag_by(tags, tag, replace, |a, b| a == b)
}

pub fn ensure_named_value_tag_by(
  tags: &[Tag],
  tag: Tag,
  replace: bool,
  matcher: impl Fn(&str, &str) -> bool,
) -> Tags {
  ensure(tags, tag, replace, |t, tag| {
    t.first() == tag.first()
      && t
        .get(1)
        .zip(tag.get(1))
        .is_some_and(|(a, b)| !a.is_empty() && matcher(a, b))
  })
}

fn relay(hints: &[String]) -> Option<&str> {
  hints.first().map(String::as_str)
}

pub fn create_a_tag_from_address_pointer(pointer: &AddressPointer) -> Tag {
  let addr = get_replaceable_address_from_pointer(pointer);
  fill_and_trim_tag(&[Some("a"), Some(&addr), relay(&pointer.relays)], 2)
}
pub fn create_e_tag_with_marker_from_event_pointer(
  pointer: &EventPointer,
  marker: impl AsRef<str>,
) -> Tag {
  fill_and_trim_tag(
    &[
      Some("e"),
      Some(&pointer.id),
      relay(&pointer.relays),
      Some(marker.as_ref()),
      pointer.author.as_deref(),
    ],
    2,
  )
}
pub fn create_e_tag_from_event_pointer(pointer: &EventPointer) -> Tag {
  fill_and_trim_tag(&[Some("e"), Some(&pointer.id), relay(&pointer.relays)], 2)
}
pub fn create_p_tag_from_profile_pointer(pointer: &ProfilePointer) -> Tag {
  fill_and_trim_tag(
    &[Some("p"), Some(&pointer.pubkey), relay(&pointer.relays)],
    2,
  )
}
pub fn create_q_tag_from_event_pointer(pointer: &EventPointer) -> Tag {
  fill_and_trim_tag(
    &[
      Some("q"),
      Some(&pointer.id),
      relay(&pointer.relays),
      pointer.author.as_deref(),
    ],
    2,
  )
}

fn merge_tag(tags: &[Tag], mut tag: Tag, marked: bool, author: Option<usize>) -> Tags {
  let mut result = tags.to_vec();
  let same = |t: &&mut Tag| {
    t.get(..2) == tag.get(..2)
      && (!marked || t.get(3).map_or("", String::as_str) == tag.get(3).map_or("", String::as_str))
  };
  if let Some(current) = result.iter_mut().find(same) {
    for index in [Some(2), author].into_iter().flatten() {
      if let Some(value) = current.get(index).filter(|v| !v.is_empty()) {
        if tag.len() <= index {
          tag.resize(index + 1, String::new());
        }
        tag[index].clone_from(value);
      }
    }
    *current = tag;
  } else {
    result.push(tag);
  }
  result
}

pub fn ensure_quote_event_pointer_tag(tags: &[Tag], pointer: &EventPointer) -> Tags {
  merge_tag(
    tags,
    create_q_tag_from_event_pointer(pointer),
    false,
    Some(3),
  )
}
pub fn ensure_marked_event_pointer_tag(
  tags: &[Tag],
  pointer: &EventPointer,
  marker: impl AsRef<str>,
) -> Tags {
  merge_tag(
    tags,
    create_e_tag_with_marker_from_event_pointer(pointer, marker),
    true,
    Some(4),
  )
}
pub fn ensure_event_pointer_tag(tags: &[Tag], pointer: &EventPointer) -> Tags {
  merge_tag(tags, create_e_tag_from_event_pointer(pointer), false, None)
}
pub fn ensure_marked_profile_pointer_tag(
  tags: &[Tag],
  pointer: &ProfilePointer,
  marker: &str,
) -> Tags {
  let tag = fill_and_trim_tag(
    &[
      Some("p"),
      Some(&pointer.pubkey),
      relay(&pointer.relays),
      Some(marker),
    ],
    2,
  );
  merge_tag(tags, tag, true, None)
}
pub fn ensure_profile_pointer_tag(tags: &[Tag], pointer: &ProfilePointer) -> Tags {
  merge_tag(
    tags,
    create_p_tag_from_profile_pointer(pointer),
    false,
    None,
  )
}
pub fn ensure_address_pointer_tag(tags: &[Tag], pointer: &AddressPointer) -> Tags {
  merge_tag(
    tags,
    create_a_tag_from_address_pointer(pointer),
    false,
    None,
  )
}
pub fn ensure_marked_address_pointer_tag(
  tags: &[Tag],
  pointer: &AddressPointer,
  marker: impl AsRef<str>,
) -> Tags {
  let addr = get_replaceable_address_from_pointer(pointer);
  let tag = fill_and_trim_tag(
    &[
      Some("a"),
      Some(&addr),
      relay(&pointer.relays),
      Some(marker.as_ref()),
    ],
    2,
  );
  merge_tag(tags, tag, true, None)
}
pub fn ensure_k_tag(tags: &[Tag], kind: u64) -> Tags {
  ensure_named_value_tag(tags, vec!["k".into(), kind.to_string()], false)
}
