use super::*;
use crate::helpers::{
  add_relay_hints_to_pointer, get_address_pointer_for_event, get_event_pointer_for_event,
  get_replaceable_address_from_pointer, nevent_encode,
};
use indexmap::IndexSet;
use url::Url;

event_cast!(Nsite, h::is_valid_nsite);
event_cast!(RootNsite, Nsite, h::is_valid_root_nsite);
event_cast!(NamedNsite, Nsite, h::is_valid_named_nsite);
event_cast!(NsiteSnapshot, Nsite, h::is_valid_nsite_snapshot);
event_cast!(Napplet, h::is_valid_napplet);
event_cast!(RootNapplet, Napplet, h::is_valid_root_napplet);
event_cast!(NamedNapplet, Napplet, h::is_valid_named_napplet);
event_cast!(NappletSnapshot, Napplet, h::is_valid_napplet_snapshot);

fn manifest_address(pointer: &EventLookup) -> Option<String> {
  match pointer {
    EventLookup::Event(p) => nevent_encode(p),
    EventLookup::Address(p) => naddr_encode(p),
  }
}

macro_rules! manifest {
  () => {
    pub fn pointer(&self) -> EventLookup {
      match get_address_pointer_for_event(&self.event, Vec::new()) {
        Some(p) => EventLookup::Address(p),
        None => EventLookup::Event(get_event_pointer_for_event(&self.event, Vec::new())),
      }
    }

    pub fn pointer_stream(&self) -> Rx<EventLookup> {
      let pointer = self.pointer();
      let mailboxes = self.store.mailboxes(&self.event.pubkey);
      with_immediate_value_or_default(mailboxes, None)
        .map(move |mailboxes| {
          let Some(mut mailboxes) = mailboxes else {
            return pointer.clone();
          };
          mailboxes.outboxes.truncate(3);
          match &pointer {
            EventLookup::Address(p) => {
              EventLookup::Address(add_relay_hints_to_pointer(p, &mailboxes.outboxes))
            }
            EventLookup::Event(p) => {
              EventLookup::Event(add_relay_hints_to_pointer(p, &mailboxes.outboxes))
            }
          }
        })
        .into_cloneable_boxed()
    }

    pub fn address(&self) -> Option<String> {
      manifest_address(&self.pointer())
    }

    pub fn address_stream(&self) -> Rx<Option<String>> {
      self
        .pointer_stream()
        .map(|p| manifest_address(&p))
        .into_cloneable_boxed()
    }

    timelines! {
      comments: Comment = comments_model,
      reactions: Reaction = reactions_model,
      zaps: Zap = event_zaps_model,
      shares: Share = shares_model,
    }
  };
}

macro_rules! ancestors {
  ($cast:ident) => {
    pub fn parent(&self) -> Rx<Option<$cast>> {
      self.reference("parent", |store| address_cast(store, self.parent_pointer()))
    }

    pub fn upstream(&self) -> Rx<Option<$cast>> {
      self.parent()
    }

    pub fn root(&self) -> Rx<Option<$cast>> {
      self.reference("root", |store| address_cast(store, self.root_pointer()))
    }
  };
}

impl Nsite {
  fields! {
    files: Vec<h::NsiteFile> = h::get_nsite_files,
    aggregate_hash: Option<&str> = h::get_nsite_aggregate_hash,
    computed_aggregate_hash: String = h::get_computed_nsite_aggregate_hash,
    description: Option<&str> = h::get_nsite_description,
    title: Option<&str> = h::get_nsite_title,
    servers: Vec<String> = h::get_nsite_servers,
    source: Option<&str> = h::get_nsite_source,
    app_pointers: Vec<AddressPointer> = h::get_nsite_app_pointers,
    host_label: Option<String> = h::get_nsite_host_label,
    parent_pointer: Option<AddressPointer> = h::get_nsite_parent_pointer,
    root_pointer: Option<AddressPointer> = h::get_nsite_root_pointer,
    is_snapshot: bool = h::is_nsite_snapshot,
    is_root: bool = h::is_root_nsite,
    is_named: bool = h::is_named_nsite,
  }
  manifest!();
  ancestors!(Nsite);

  pub fn url(&self, host: &str) -> Option<Url> {
    h::get_nsite_url(&self.event, host)
  }
  pub fn resolve_path(&self, path: &str) -> Option<h::NsiteFile> {
    h::resolve_nsite_path(&self.event, path)
  }

  pub fn servers_stream(&self) -> Rx<Vec<Url>> {
    self.reference("servers", |store| {
      let hints: IndexSet<_> = self
        .servers()
        .iter()
        .filter_map(|s| h::normalize_blossom_server(s).ok())
        .collect();
      let servers = self.author().map_or_else(
        |_| store.blossom_servers(&self.event.pubkey),
        |author| author.blossom_servers(),
      );
      servers
        .map(move |servers| {
          let mut seen = hints.clone();
          seen.extend(servers.unwrap_or_default());
          seen.into_iter().collect()
        })
        .into_cloneable_boxed()
    })
  }
}

macro_rules! nsite_versions {
  ($name:ident) => {
    impl $name {
      pub fn coordinate(&self) -> String {
        get_replaceable_address_from_pointer(&pointer(&self.event))
      }

      timelines! {
        snapshots: NsiteSnapshot = nsite_snapshots_model,
        copies: Nsite = nsite_copies_model,
        lineage: Nsite = nsite_lineage_model,
      }
    }
  };
}

nsite_versions!(RootNsite);
nsite_versions!(NamedNsite);

impl NamedNsite {
  pub fn identifier(&self) -> &str {
    get_replaceable_identifier(&self.event)
  }
}

impl Napplet {
  fields! {
    artifact_hash: Option<&str> = h::get_napplet_artifact_hash,
    description: &str = h::get_napplet_description,
    title: Option<&str> = h::get_napplet_title,
    archetypes: Vec<String> = h::get_napplet_archetypes,
    intents: Vec<h::NappletIntent> = h::get_napplet_intents,
    required_domains: Vec<String> = h::get_napplet_required_domains,
    optional_domains: Vec<String> = h::get_napplet_optional_domains,
    icon: Option<h::NappletIcon> = h::get_napplet_icon,
    servers: Vec<String> = h::get_napplet_servers,
    source: Option<&str> = h::get_napplet_source,
    is_snapshot: bool = h::is_napplet_snapshot,
    is_root: bool = h::is_root_napplet,
    is_named: bool = h::is_named_napplet,
  }
  manifest!();
}

macro_rules! napplet_versions {
  ($name:ident) => {
    impl $name {
      pub fn coordinate(&self) -> String {
        get_replaceable_address_from_pointer(&pointer(&self.event))
      }

      fn versions(&self, tag: &str) -> Rx<Vec<NappletSnapshot>> {
        self.reference(format!("versions:{tag}"), |store| {
          let filter = m::tagged(&[h::NAPPLET_SNAPSHOT_KIND], tag, &self.coordinate());
          cast_timeline_stream(store.timeline(&[filter]), store)
        })
      }

      pub fn snapshots(&self) -> Rx<Vec<NappletSnapshot>> {
        self.versions("a")
      }
      pub fn lineage(&self) -> Rx<Vec<NappletSnapshot>> {
        self.versions("A")
      }
    }
  };
}

napplet_versions!(RootNapplet);
napplet_versions!(NamedNapplet);

impl NamedNapplet {
  pub fn identifier(&self) -> &str {
    get_replaceable_identifier(&self.event)
  }
}

impl NappletSnapshot {
  fields! {
    parent_pointer: Option<AddressPointer> = h::get_napplet_parent_pointer,
    root_pointer: Option<AddressPointer> = h::get_napplet_root_pointer,
  }
  ancestors!(Napplet);
}

impl User {
  pub fn nsites(&self) -> Rx<Vec<Nsite>> {
    self.reference("nsites", |store| {
      cast_timeline_stream(m::user_nsites_model(store, self.pubkey()), store)
    })
  }

  pub fn nsite(&self) -> Rx<Option<RootNsite>> {
    self.reference("nsite", |store| {
      cast_event_stream(m::root_nsite_model(store, self.pointer()), store)
    })
  }

  pub fn nsite_snapshots(&self) -> Rx<Vec<NsiteSnapshot>> {
    self.reference("nsite_snapshots", |store| {
      cast_timeline_stream(m::user_nsite_snapshots_model(store, self.pubkey()), store)
    })
  }

  pub fn napplets(&self) -> Rx<Vec<Napplet>> {
    self.reference("napplets", |_| {
      self.cast_timeline(&[m::authored(
        &[h::NAPPLET_ROOT_KIND, h::NAPPLET_KIND],
        self.pubkey(),
      )])
    })
  }

  pub fn napplet(&self) -> Rx<Option<RootNapplet>> {
    self.reference("napplet", |store| {
      cast_event_stream(self.replaceable(h::NAPPLET_ROOT_KIND, None), store)
    })
  }
}

impl Profile {
  pub fn nsite(&self) -> Rx<Option<RootNsite>> {
    self.author().map_or_else(|_| of(None), |user| user.nsite())
  }

  pub fn nsites(&self) -> Rx<Vec<Nsite>> {
    self
      .author()
      .map_or_else(|_| of(Vec::new()), |user| user.nsites())
  }
}
