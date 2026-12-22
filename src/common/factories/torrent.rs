use super::*;
pub use crate::common::helpers::{
  TorrentExternalIdentifier, TorrentExternalIdentifierPrefix, TorrentFile,
};
use op::torrent;

factories! { TorrentFactory=2003; }
impl TorrentFactory {
  pub fn create(info_hash: &str, content: Option<&str>) -> Self {
    Self::blank()
      .info_hash(info_hash)
      .content(content.unwrap_or_default())
  }
  strings!(info_hash=>torrent::set_torrent_info_hash,title=>torrent::set_torrent_title,
    category_path=>torrent::set_torrent_category_path, remove_file=>torrent::remove_torrent_file,
    add_tracker=>torrent::add_torrent_tracker,remove_tracker=>torrent::remove_torrent_tracker,
    add_search_tag=>torrent::add_torrent_search_tag,remove_search_tag=>torrent::remove_torrent_search_tag,
    remove_external_id=>torrent::remove_torrent_external_identifier);
  resets!(clear_category_path=>torrent::remove_torrent_category_path,clear_category=>torrent::remove_torrent_category);
  fields!(category:u64=>torrent::set_torrent_category);
  pub fn add_file(self, file: TorrentFile) -> Self {
    self.transform(move |draft| torrent::add_torrent_file(draft, &file))
  }
  pub fn add_external_id(self, id: TorrentExternalIdentifier) -> Self {
    self.transform(move |draft| torrent::add_torrent_external_identifier(draft, &id))
  }
  pub fn files(self, files: Vec<TorrentFile>) -> Self {
    self.transform(move |draft| {
      for file in &files {
        torrent::add_torrent_file(draft, file);
      }
    })
  }
  pub fn trackers(self, urls: Vec<String>) -> Self {
    self.transform(move |draft| {
      for url in &urls {
        torrent::add_torrent_tracker(draft, url);
      }
    })
  }
  pub fn search_tags(self, tags: Vec<String>) -> Self {
    self.transform(move |draft| {
      for tag in &tags {
        torrent::add_torrent_search_tag(draft, tag);
      }
    })
  }
  pub fn external_ids(self, ids: Vec<TorrentExternalIdentifier>) -> Self {
    self.transform(move |draft| {
      for id in &ids {
        torrent::add_torrent_external_identifier(draft, id);
      }
    })
  }
}
