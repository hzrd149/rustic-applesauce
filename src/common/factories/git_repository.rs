use super::*;
use crate::common::helpers::is_valid_git_repository;
use op::git_repository as repo;

factories! {GitRepositoryFactory=30617,is_valid_git_repository;}

impl GitRepositoryFactory {
  pub fn create(identifier: &str) -> Self {
    Self::blank().identifier(identifier)
  }
  strings!(identifier=>repo::set_git_repository_identifier,
    add_web_url=>repo::add_git_repository_web_url,remove_web_url=>repo::remove_git_repository_web_url,
    add_clone=>repo::add_git_repository_clone_url,remove_clone=>repo::remove_git_repository_clone_url,
    maintainer=>repo::add_git_repository_maintainer,remove_maintainer=>repo::remove_git_repository_maintainer,
    hashtag=>repo::add_git_repository_hashtag,remove_hashtag=>repo::remove_git_repository_hashtag);
  optional_strings!(name=>repo::set_git_repository_name,description=>repo::set_git_repository_description,
    earliest_unique_commit=>repo::set_git_repository_earliest_unique_commit);
  try_strings!(add_relay=>repo::add_git_repository_relay,remove_relay=>repo::remove_git_repository_relay);
  pub fn set_web_urls(self, values: Vec<String>) -> Self {
    self.transform(move |draft| repo::set_git_repository_web_urls(draft, &values))
  }
  pub fn set_clone_urls(self, values: Vec<String>) -> Self {
    self.transform(move |draft| repo::set_git_repository_clone_urls(draft, &values))
  }
  pub fn set_relays(self, values: Vec<String>) -> Self {
    self.try_transform(move |draft| repo::set_git_repository_relays(draft, &values))
  }
  pub fn set_maintainers(self, values: Vec<String>) -> Self {
    self.transform(move |draft| repo::set_git_repository_maintainers(draft, &values))
  }
  pub fn set_hashtags(self, values: Vec<String>) -> Self {
    self.transform(move |draft| repo::set_git_repository_hashtags(draft, &values))
  }
  pub fn upstream(self, pointer: Option<AddressPointer>) -> Self {
    self.try_transform(move |draft| repo::set_git_repository_upstream(draft, pointer.as_ref()))
  }
}
