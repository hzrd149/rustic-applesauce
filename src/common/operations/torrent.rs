use super::*;
use common::{TorrentExternalIdentifier, TorrentExternalIdentifierPrefix, TorrentFile};

setters!(set_torrent_info_hash:&str=>"x",set_torrent_title:&str=>"title");

pub fn add_torrent_file(draft: &mut Draft, file: &TorrentFile) {
  let mut tag = pair("file", &file.name);
  tag.extend(file.size.map(|s| s.to_string()));
  draft.tags.push(tag);
}
pub fn remove_torrent_file(draft: &mut Draft, name: &str) {
  remove(&mut draft.tags, "file", name);
}
pub fn add_torrent_tracker(draft: &mut Draft, value: &str) {
  draft.tags.push(pair("tracker", value));
}
pub fn remove_torrent_tracker(draft: &mut Draft, value: &str) {
  remove(&mut draft.tags, "tracker", value);
}

fn prefixed(draft: &mut Draft, prefix: &str, value: Option<&str>) {
  let mut pending = value.map(|value| pair("i", format!("{prefix}{value}")));
  draft.tags.retain_mut(|tag| {
    if !named(tag, "i") || !field(tag, 1).starts_with(prefix) {
      return true;
    }
    if let Some(replacement) = pending.take() {
      *tag = replacement;
      true
    } else {
      false
    }
  });
  draft.tags.extend(pending);
}

pub fn set_torrent_category(draft: &mut Draft, id: u64) {
  prefixed(draft, "newznab:", Some(&id.to_string()));
}
pub fn remove_torrent_category(draft: &mut Draft) {
  prefixed(draft, "newznab:", None);
}
pub fn add_torrent_search_tag(draft: &mut Draft, value: &str) {
  draft.tags.push(pair("t", value));
}
pub fn remove_torrent_search_tag(draft: &mut Draft, value: &str) {
  remove(&mut draft.tags, "t", value);
}
pub fn set_torrent_category_path(draft: &mut Draft, path: &str) {
  prefixed(draft, "tcat:", Some(path));
}
pub fn remove_torrent_category_path(draft: &mut Draft) {
  prefixed(draft, "tcat:", None);
}
pub fn add_torrent_external_identifier(draft: &mut Draft, input: &TorrentExternalIdentifier) {
  draft.tags.push(pair("i", &input.identifier));
}
pub fn add_torrent_external_identifier_by_parts(
  draft: &mut Draft,
  prefix: TorrentExternalIdentifierPrefix,
  id: &str,
  media_type: Option<&str>,
) {
  add_torrent_external_identifier(
    draft,
    &common::create_torrent_external_identifier(prefix, id, media_type),
  );
}
pub fn remove_torrent_external_identifier(draft: &mut Draft, identifier: &str) {
  remove(&mut draft.tags, "i", identifier);
}
