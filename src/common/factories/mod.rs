use crate::Event;
use crate::common::operations::{self as op, Outcome};
use crate::factory::{
  EventFactory, EventTemplate, FactoryError, Tags, blank_event_template, to_event_template,
};
use crate::helpers::{AddressPointer, EventPointer, ProfilePointer};

#[derive(Clone, Copy, Debug, Default)]
pub struct Kind<const KIND: u64, const GROUP: bool = false>;

impl<const KIND: u64, const GROUP: bool> EventFactory<Kind<KIND, GROUP>> {
  fn blank() -> Self {
    Self::typed(blank_event_template(KIND))
  }
}

fn edit<K>(event: &Event, valid: bool) -> Outcome<EventFactory<K>> {
  if !valid {
    return Err(FactoryError::Invalid(
      "Event does not match the requested factory",
    ));
  }
  Ok(EventFactory::typed(to_event_template(event)))
}

fn edit_tags<K>(
  factory: EventFactory<K>,
  hidden: bool,
  operation: impl Fn(&mut Tags) -> Outcome + Send + Sync + 'static,
) -> EventFactory<K> {
  if hidden {
    factory.try_modify_hidden_tags(operation)
  } else {
    factory.try_transform(move |draft| operation(&mut draft.tags))
  }
}

// Each specialization retains the core factory's ordered signer-aware pipeline.
macro_rules! factories {
  ($($name:ident = $kind:literal $(, $validator:path)?;)+) => {
    $(
      pub type $name = EventFactory<Kind<$kind>>;
      impl $name {
        pub fn modify(event: &Event) -> Outcome<Self> {
          edit(event, event.kind == $kind $(&& $validator(event))?)
        }
      }
    )+
  }
}

macro_rules! blank_factories {
  ($($name:ident = $kind:literal;)+) => {
    factories!($($name = $kind;)+);
    $(impl $name {
      pub fn create() -> Self { Self::blank() }
    })+
  }
}

// isKind in Applesauce checks the author's lowercase public key as well as
// the kind. Factories that compare only event.kind use factories! instead.
macro_rules! checked_factories {
  ($($name:ident = $kind:literal;)+) => {
    $(
      pub type $name = EventFactory<Kind<$kind>>;
      impl $name {
        pub fn modify(event: &Event) -> Outcome<Self> {
          edit(event, crate::helpers::is_kind(event, &[$kind]))
        }
      }
    )+
  }
}

macro_rules! strings {
  ($($func:ident => $op:path),+ $(,)?) => {
    $(pub fn $func(self, value: impl Into<String>) -> Self {
      let value = value.into();
      self.transform(move |draft| $op(draft, &value))
    })+
  };
}

macro_rules! optional_strings {
  ($($func:ident=>$op:path),+ $(,)?)=>{
    $(pub fn $func<'a>(self,value: impl Into<Option<&'a str>>)->Self{
      let value=value.into().map(str::to_owned);
      self.transform(move|draft|$op(draft,value.as_deref()))
    })+
  };
}

macro_rules! try_strings {
  ($($func:ident => $op:path),+ $(,)?) => {
    $(pub fn $func(self, value: impl Into<String>) -> Self {
      let value = value.into();
      self.try_transform(move |draft| $op(draft, &value))
    })+
  };
}

macro_rules! fields {
  ($($func:ident : $typ:ty => $op:path),+ $(,)?) => {
    $(pub fn $func(self, value: $typ) -> Self {
      self.transform(move |draft| $op(draft, value))
    })+
  };
}

macro_rules! resets {
  ($($func:ident => $op:path),+ $(,)?) => {
    $(pub fn $func(self) -> Self { self.transform($op) })+
  };
}

mod lists;
pub use lists::*;

#[cfg(test)]
mod tests;
macro_rules! text_methods {
  () => {
    pub fn text(
      self,
      content: impl Into<String>,
      options: crate::factory::TextContentOptions,
    ) -> Self {
      let content = content.into();
      self.transform(move |draft| {
        crate::factory::operations::set_short_text_content(draft, &content, &options)
      })
    }
  };
}

macro_rules! hashtag_methods {
  () => {
    strings!(add_hashtag=>op::hashtags::add_hashtag);
    pub fn hashtags(self,hashtags:Vec<String>)->Self {
      self.transform(move |draft| op::hashtags::include_hashtags(draft,&hashtags))
    }
  };
}

macro_rules! zap_method {
  () => {
    pub fn zap_split(self, options: op::zap_split::ZapOptions) -> Self {
      self.transform(move |draft| op::zap_split::set_zap_split(draft, &options))
    }
  };
}

mod messages;
pub use messages::*;
mod groups;
pub use groups::*;
mod apps;
pub use apps::*;
mod schedule;
pub use schedule::*;
mod manifests;
pub use manifests::{
  NamedNappletFactory, NamedNsiteFactory, NappletSnapshotFactory, NsiteFile, NsiteSnapshotFactory,
  RootNappletFactory, RootNsiteFactory,
};
mod nostr_web_token;
pub use nostr_web_token::*;
mod badges;
pub use badges::*;
mod zaps;
pub use zaps::*;
mod streams;
pub use streams::*;
mod torrent;
pub use torrent::*;
mod media;
pub use media::*;
mod social;
pub use social::*;
mod git_repository;
pub use git_repository::*;
mod git;
pub use git::{
  AppliedPatch, GitAppliedStatusFactory, GitClosedStatusFactory, GitDraftStatusFactory,
  GitIssueFactory, GitOpenStatusFactory, GitPatchCommitter, GitPatchFactory, GitPatchRoot,
  GitPatchTarget, GitPullRequestFactory, GitPullRequestUpdateFactory, GitRepositoryPointer,
};
pub mod internal {
  pub use super::git::{
    GitPullRequestFetch, GitPullRequestFetchFactory, GitStatusTarget, GitStatusTargetFactory,
    GitThread, GitThreadFactory,
  };
  pub use super::manifests::{
    NappletManifest, NappletManifestFactory, NsiteManifest, NsiteManifestFactory,
  };
}
mod options;
pub use options::*;
mod typed;
pub use typed::*;
