use super::*;
use crate::{common::helpers as common, helpers as core};
pub use common::NsiteFile;
use op::{napplet as app, nsite as site};

#[derive(Clone, Copy, Debug)]
pub struct NsiteManifest<const KIND: u64>;
#[derive(Clone, Copy, Debug)]
pub struct NappletManifest<const KIND: u64>;
pub type NsiteManifestFactory<const N: u64> = EventFactory<NsiteManifest<N>>;
pub type NappletManifestFactory<const N: u64> = EventFactory<NappletManifest<N>>;

macro_rules! manifests {
  ($($name:ident = $manifest:ident < $kind:literal >, $validator:path;)+) => {
    $(
      pub type $name = $manifest<$kind>;
      impl $name {
        pub fn modify(event: &Event) -> Outcome<Self> {
          edit(event, $validator(event))
        }
      }
    )+
  }
}
manifests! {
  RootNsiteFactory=NsiteManifestFactory<15128>, common::is_valid_root_nsite;
  NamedNsiteFactory=NsiteManifestFactory<35128>, common::is_valid_named_nsite;
  NsiteSnapshotFactory=NsiteManifestFactory<5128>, common::is_valid_nsite_snapshot;
  RootNappletFactory=NappletManifestFactory<15129>, common::is_valid_root_napplet;
  NamedNappletFactory=NappletManifestFactory<35129>, common::is_valid_named_napplet;
  NappletSnapshotFactory=NappletManifestFactory<5129>, common::is_valid_napplet_snapshot;
}

macro_rules! lineage {
  ($parent:path,$root:path) => {
    pub fn parent(self, value: Option<Address>) -> Self {
      self.try_transform(move |draft| $parent(draft, value.as_ref()))
    }
    pub fn root(self, value: Option<Address>) -> Self {
      self.try_transform(move |draft| $root(draft, value.as_ref()))
    }
  };
}

fn copy_template(source: &Event, kind: u64, keep_root: bool) -> EventTemplate {
  let mut draft = blank_event_template(kind);
  draft.content.clone_from(&source.content);
  draft.tags = source
    .tags
    .iter()
    .filter(|tag| match op::field(tag, 0) {
      "d" | "a" => false,
      "A" => keep_root,
      _ => true,
    })
    .cloned()
    .collect();
  draft
}

impl<const N: u64> NsiteManifestFactory<N> {
  fn with_files(files: Vec<NsiteFile>) -> Self {
    Self::typed(blank_event_template(N))
      .try_transform(move |draft| site::initialize_files(draft, &files))
  }
  fn copy_from(site: &Event) -> Outcome<Self> {
    if !common::is_valid_nsite(site) || common::is_nsite_snapshot(site) {
      return Err(FactoryError::Invalid("Expected a root or named nsite"));
    }
    let mut factory = Self::typed(copy_template(site, N, true)).parent(Some(site.into()));
    if N != common::NSITE_SNAPSHOT_KIND && common::get_nsite_root_pointer(site).is_none() {
      factory = factory.root(Some(site.into()));
    }
    Ok(factory)
  }
  pub fn file(self, path: impl Into<String>, hash: impl Into<String>) -> Self {
    let (path, hash) = (path.into(), hash.into());
    self.try_transform(move |draft| site::set_nsite_file(draft, &path, &hash))
  }
  strings!(remove_file=>site::remove_nsite_file,server=>site::add_nsite_server,remove_server=>site::remove_nsite_server);
  resets!(aggregate=>site::update_nsite_aggregate_hash);
  optional_strings!(title=>site::set_nsite_title, description=>site::set_nsite_description,source=>site::set_nsite_source);
  pub fn app(self, pointer: impl Into<Address>) -> Self {
    let pointer = pointer.into();
    self.try_transform(move |draft| site::add_nsite_app(draft, &pointer))
  }
  pub fn remove_app(self, pointer: impl Into<Address>) -> Self {
    let pointer = pointer.into();
    self.try_transform(move |draft| site::remove_nsite_app(draft, &pointer))
  }
  lineage!(site::set_nsite_parent, site::set_nsite_root);
}

impl RootNsiteFactory {
  pub fn create(files: Vec<NsiteFile>) -> Self {
    Self::with_files(files)
  }
  pub fn copy(site: &Event) -> Outcome<Self> {
    Self::copy_from(site)
  }
}

impl NamedNsiteFactory {
  pub fn create(identifier: &str, files: Vec<NsiteFile>) -> Self {
    Self::with_files(files).identifier(identifier)
  }
  pub fn copy(site: &Event, identifier: &str) -> Outcome<Self> {
    Ok(Self::copy_from(site)?.identifier(identifier))
  }
  try_strings!(identifier=>site::set_nsite_identifier);
}

impl NsiteSnapshotFactory {
  pub fn create(site: &Event) -> Outcome<Self> {
    if !site
      .tags
      .iter()
      .any(|tag| op::named(tag, "x") && op::field(tag, 2) == "aggregate")
    {
      return Err(FactoryError::Invalid(
        "Expected a root or named nsite with an aggregate hash",
      ));
    }
    Self::copy_from(site)
  }
}

impl<const N: u64> NappletManifestFactory<N> {
  try_strings!(artifact=>app::set_napplet_artifact_hash);
  strings!(description=>app::set_napplet_description,
    archetype=>app::add_napplet_archetype, remove_archetype=>app::remove_napplet_archetype,
    remove_intent=>app::remove_napplet_intent,
    requires=>app::add_napplet_required_domain,remove_requires=>app::remove_napplet_required_domain,
    optional=>app::add_napplet_optional_domain,remove_optional=>app::remove_napplet_optional_domain,
    server=>app::add_napplet_server, remove_server=>app::remove_napplet_server);
  optional_strings!(title=>app::set_napplet_title,source=>app::set_napplet_source);
  pub fn intent(self, intent: &str, params: Vec<String>) -> Self {
    let intent = intent.to_owned();
    self.transform(move |draft| app::add_napplet_intent(draft, &intent, &params))
  }
  pub fn icon(self, hash: Option<&str>, mime_type: Option<&str>) -> Self {
    let (hash, mime_type) = (hash.map(str::to_owned), mime_type.map(str::to_owned));
    self.try_transform(move |draft| {
      app::set_napplet_icon(draft, hash.as_deref(), mime_type.as_deref())
    })
  }
  lineage!(app::set_napplet_parent, app::set_napplet_root);
}

impl RootNappletFactory {
  pub fn create(hash: &str, description: &str) -> Self {
    Self::typed(blank_event_template(common::NAPPLET_ROOT_KIND))
      .artifact(hash)
      .description(description)
  }
}

impl NamedNappletFactory {
  pub fn create(identifier: &str, hash: &str, description: &str) -> Self {
    Self::typed(blank_event_template(common::NAPPLET_KIND))
      .identifier(identifier)
      .artifact(hash)
      .description(description)
  }
  strings!(identifier=>app::set_napplet_identifier);
}

impl NappletSnapshotFactory {
  pub fn create(napplet: &Event) -> Outcome<Self> {
    if !common::is_valid_napplet(napplet) {
      return Err(FactoryError::Invalid("Expected a napplet manifest event"));
    }
    let lineage = |name: &str| {
      if common::is_napplet_snapshot(napplet) {
        napplet
          .tags
          .iter()
          .find(|tag| op::named(tag, name) && !op::field(tag, 1).is_empty())
          .map(|tag| Address::from(op::field(tag, 1)))
      } else {
        core::get_replaceable_address(napplet).map(Address::from)
      }
    };
    Ok(
      Self::typed(copy_template(napplet, common::NAPPLET_SNAPSHOT_KIND, false))
        .parent(lineage("a"))
        .root(lineage("A")),
    )
  }
}
