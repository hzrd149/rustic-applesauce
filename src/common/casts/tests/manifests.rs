use super::*;
use crate::{
  common::helpers::{NappletIntent, NsiteFile},
  helpers::{ProfilePointer, get_address_pointer_for_event, get_event_pointer_for_event},
};

pub(super) fn site(n: u64, kind: u64, extra: &[&[&str]]) -> Event {
  let mut site = event(n, kind, &[&["path", "/index.html", ALICE]]);
  let hash = h::get_computed_nsite_aggregate_hash(&site);
  site.tags.extend(tags(&[&["x", &hash, "aggregate"]]));
  site.tags.extend(tags(extra));
  site
}

pub(super) fn addressed_comment(n: u64, kind: u64, coordinate: &str) -> Event {
  event(
    n,
    1111,
    &[
      &["A", coordinate],
      &["K", &kind.to_string()],
      &["P", ALICE],
      &["a", coordinate],
      &["k", &kind.to_string()],
      &["p", ALICE],
    ],
  )
}

fn outboxes(n: u64) -> Event {
  event(
    n,
    10002,
    &[
      &["r", "wss://one.test", "write"],
      &["r", "wss://two.test", "write"],
      &["r", "wss://three.test", "write"],
      &["r", "wss://four.test", "write"],
    ],
  )
}

#[test]
fn nsite_models_resolve_snapshots_hashes_and_valid_replacements() {
  let store = seeded(&[]);
  let roots = probe(m::root_nsite_model(&store, ALICE));
  let root = site(1, 15128, &[]);
  let replacement = site(2, 15128, &[&["title", "New"]]);
  store.add(root.clone()).unwrap();
  store.add(replacement.clone()).unwrap();
  assert_eq!(roots.values(), [None, Some(root), Some(replacement)]);
  store.add(event(3, 15128, &[])).unwrap();
  assert_eq!(roots.last(), None);
  let profile = ProfilePointer::from(ALICE);
  let sites = probe(m::user_nsites_model(&store, &profile));
  let named = site(4, 35128, &[&["d", "blog"]]);
  let coordinate = format!("35128:{ALICE}:blog");
  let saved = site(5, 5128, &[&["a", &coordinate]]);
  let author = by(site(6, 15128, &[]), BOB);
  for e in [&named, &saved, &author] {
    store.add(e.clone()).unwrap();
  }
  assert_eq!(sites.last(), std::slice::from_ref(&named));
  let address = get_address_pointer_for_event(&named, vec![]).unwrap();
  let pointer = get_event_pointer_for_event(&saved, vec![]);
  assert_eq!(
    snapshot(m::nsite_model(&store, &address)),
    Some(named.clone())
  );
  assert_eq!(
    snapshot(m::nsite_model(&store, &pointer)),
    Some(saved.clone())
  );
  assert_eq!(
    snapshot(m::nsite_model(&store, &saved.id)),
    Some(saved.clone())
  );
  assert_eq!(
    snapshot(m::nsite_model(&store, &saved)),
    Some(saved.clone())
  );
  let hash = h::get_nsite_aggregate_hash(&named).unwrap();
  assert_eq!(
    snapshot(m::nsites_by_hash_model(&store, hash)),
    [author, saved.clone(), named]
  );
  assert_eq!(
    snapshot(m::user_nsite_snapshots_model(&store, &profile)),
    std::slice::from_ref(&saved)
  );
  assert_eq!(
    snapshot(m::nsite_snapshots_model(&store, &address)),
    std::slice::from_ref(&saved)
  );
  assert_eq!(
    snapshot(m::nsite_snapshots_model(&store, &coordinate)),
    [saved]
  );
  assert!(snapshot(m::nsite_copies_model(&store, &pointer)).is_empty());
}

#[test]
fn nsite_casts_validate_kinds_resolve_files_and_enrich_addresses_with_outboxes() {
  let root = site(1, 15128, &[]);
  let named = site(
    2,
    35128,
    &[
      &["d", "blog"],
      &["title", "Blog"],
      &["description", "A blog"],
      &["source", "git"],
      &["server", "https://hint.example.com"],
      &[
        "app",
        &format!("31990:{ALICE}:app"),
        "wss://relay.example.com",
      ],
    ],
  );
  let coordinate = format!("35128:{ALICE}:blog");
  let saved = site(3, 5128, &[&["a", &coordinate]]);
  let servers = event(
    4,
    10063,
    &[
      &["server", "https://author.example.com"],
      &["server", "https://hint.example.com"],
    ],
  );
  let store = seeded(&[&root, &named, &saved, &servers]);
  assert!(Nsite::new(event(5, 1, &[]), &store).is_err());
  assert!(RootNsite::new(named.clone(), &store).is_err());
  assert!(NamedNsite::new(root.clone(), &store).is_err());
  assert!(NsiteSnapshot::new(named.clone(), &store).is_err());
  assert!(RootNsite::new(root, &store).unwrap().is_root());
  let blog = NamedNsite::new(named.clone(), &store).unwrap();
  let snap = NsiteSnapshot::new(saved, &store).unwrap();
  assert!(snap.is_snapshot());
  assert!(blog.is_named());
  assert_eq!(blog.identifier(), "blog");
  assert_eq!(blog.title(), Some("Blog"));
  assert_eq!(blog.description(), Some("A blog"));
  assert_eq!(
    blog.files(),
    [NsiteFile {
      path: "/index.html".into(),
      sha256: ALICE.into()
    }]
  );
  assert_eq!(blog.source(), Some("git"));
  assert_eq!(
    blog.aggregate_hash(),
    Some(blog.computed_aggregate_hash().as_str())
  );
  assert_eq!(blog.resolve_path("/").unwrap().sha256, ALICE);
  let host = format!("{}.nsite.example", blog.host_label().unwrap());
  assert_eq!(
    blog.url("nsite.example").unwrap().host_str(),
    Some(host.as_str())
  );
  assert_eq!(blog.servers(), ["https://hint.example.com"]);
  let hints = snapshot(blog.servers_stream());
  assert_eq!(
    hints.iter().map(url::Url::as_str).collect::<Vec<_>>(),
    ["https://hint.example.com/", "https://author.example.com/"]
  );
  assert_eq!(
    blog.app_pointers(),
    [AddressPointer {
      kind: 31990,
      pubkey: ALICE.into(),
      identifier: "app".into(),
      relays: vec!["wss://relay.example.com/".into()]
    }]
  );
  assert!(blog.address().unwrap().starts_with("naddr1"));
  assert!(snap.address().unwrap().starts_with("nevent1"));
  let live = probe(blog.pointer_stream());
  assert_eq!(live.last(), blog.pointer());
  store.add(outboxes(6)).unwrap();
  assert!(
    matches!(live.last(), EventLookup::Address(p) if p.identifier == "blog" && p.relays.len()==3)
  );
  assert!(matches!(snapshot(snap.pointer_stream()), EventLookup::Event(p) if p.relays.len()==3));
  assert_ne!(snapshot(blog.address_stream()), blog.address());
  let invalid_owner = Nsite::new(by(named, "invalid"), &store).unwrap();
  assert_eq!(snapshot(invalid_owner.servers_stream()).len(), 1);
}

#[test]
fn nsite_lineage_and_social_views_distinguish_direct_copies_from_snapshots() {
  let root = site(1, 15128, &[]);
  let named = site(2, 35128, &[&["d", "blog"]]);
  let coordinate = format!("35128:{ALICE}:blog");
  let saved = site(3, 5128, &[&["a", &coordinate]]);
  let copy = by(
    site(
      4,
      35128,
      &[&["d", "copy"], &["a", &coordinate], &["A", &coordinate]],
    ),
    BOB,
  );
  let comment = addressed_comment(5, 35128, &coordinate);
  let store = seeded(&[&root, &named, &saved, &copy, &comment]);
  let blog = NamedNsite::new(named.clone(), &store).unwrap();
  assert_eq!(blog.coordinate(), coordinate);
  assert_eq!(snapshot(blog.snapshots())[0].event, saved);
  assert_eq!(snapshot(blog.copies())[0].event, copy);
  assert_eq!(snapshot(blog.lineage())[0].event, copy);
  assert_eq!(
    snapshot(m::nsite_copies_model(&store, &coordinate)),
    std::slice::from_ref(&copy)
  );
  assert_eq!(
    snapshot(m::nsite_lineage_model(&store, &coordinate)),
    std::slice::from_ref(&copy)
  );
  let derived = Nsite::new(copy, &store).unwrap();
  assert_eq!(derived.parent_pointer().unwrap().identifier, "blog");
  assert_eq!(derived.root_pointer(), derived.parent_pointer());
  assert_eq!(snapshot(derived.parent()).unwrap().event, named);
  assert_eq!(snapshot(derived.upstream()).unwrap().event, named);
  assert_eq!(snapshot(derived.root()).unwrap().event, named);
  assert_eq!(
    snapshot(NsiteSnapshot::new(saved.clone(), &store).unwrap().parent())
      .unwrap()
      .event,
    named
  );
  assert_eq!(snapshot(blog.root()), None);
  assert_eq!(snapshot(blog.comments())[0].event, comment);
  assert!(snapshot(blog.reactions()).is_empty());
  assert!(snapshot(blog.shares()).is_empty());
  assert!(snapshot(blog.zaps()).is_empty());
  let author = cast_user(ALICE, &store).unwrap();
  assert_eq!(snapshot(author.nsite()).unwrap().event, root);
  assert_eq!(snapshot(author.nsites()).len(), 2);
  assert_eq!(snapshot(author.nsite_snapshots())[0].event, saved);
  let profile = Profile::new(text(event(6, 0, &[]), "{}"), &store).unwrap();
  assert_eq!(snapshot(profile.nsite()).unwrap().event, root);
  assert_eq!(snapshot(profile.nsites()).len(), 2);
  let unknown = Profile::new(by(profile.event.clone(), "invalid"), &store).unwrap();
  assert_eq!(snapshot(unknown.nsite()), None);
  assert!(snapshot(unknown.nsites()).is_empty());
  let home = RootNsite::new(root, &store).unwrap();
  assert_eq!(home.coordinate(), format!("15128:{ALICE}:"));
  assert!(snapshot(home.snapshots()).is_empty());
  assert!(snapshot(home.copies()).is_empty());
  assert!(snapshot(home.lineage()).is_empty());
}

#[test]
fn napplet_views_validate_manifest_kinds_and_resolve_snapshot_relationships() {
  let root = text(event(1, 15129, &[&["x", ALICE]]), "Root");
  let named = text(
    event(
      2,
      35129,
      &[
        &["d", "feed"],
        &["x", ALICE],
        &["title", "Feed"],
        &["z", "feed"],
        &["i", "napplet:feed/edit", "filters"],
        &["R", "relay"],
        &["O", "theme"],
        &["icon", BOB, "image/png"],
        &["server", "https://test"],
        &["source", "git"],
      ],
    ),
    "A feed viewer",
  );
  let origin = format!("15129:{ALICE}:");
  let coordinate = format!("35129:{ALICE}:feed");
  let saved = text(
    event(
      3,
      5129,
      &[&["x", ALICE], &["a", &coordinate], &["A", &origin]],
    ),
    "Feed v1",
  );
  let comment = addressed_comment(4, 35129, &coordinate);
  let store = seeded(&[&root, &named, &saved, &comment]);
  for e in [&root, &named, &saved] {
    assert_eq!(
      Napplet::new(e.clone(), &store).unwrap().artifact_hash(),
      Some(ALICE)
    );
  }
  assert!(Napplet::new(event(5, 1, &[]), &store).is_err());
  assert!(RootNapplet::new(named.clone(), &store).is_err());
  assert!(NamedNapplet::new(root.clone(), &store).is_err());
  assert!(NappletSnapshot::new(named.clone(), &store).is_err());
  let home = RootNapplet::new(root.clone(), &store).unwrap();
  let feed = NamedNapplet::new(named.clone(), &store).unwrap();
  let snap = NappletSnapshot::new(saved.clone(), &store).unwrap();
  assert!(home.is_root());
  assert_eq!(home.coordinate(), origin);
  assert_eq!(feed.coordinate(), coordinate);
  assert!(feed.is_named());
  assert!(!feed.is_snapshot());
  assert_eq!(feed.identifier(), "feed");
  assert_eq!(feed.title(), Some("Feed"));
  assert_eq!(feed.description(), "A feed viewer");
  assert_eq!(feed.archetypes(), ["feed"]);
  assert_eq!(
    feed.intents(),
    [NappletIntent {
      intent: "napplet:feed/edit".into(),
      params: vec!["filters".into()]
    }]
  );
  assert_eq!(feed.required_domains(), ["relay"]);
  assert_eq!(feed.optional_domains(), ["theme"]);
  assert_eq!(feed.icon().unwrap().sha256, BOB);
  assert_eq!(feed.servers(), ["https://test"]);
  assert_eq!(feed.source(), Some("git"));
  assert_eq!(snapshot(feed.comments())[0].event, comment);
  assert!(snapshot(feed.reactions()).is_empty());
  assert!(snapshot(feed.shares()).is_empty());
  assert!(snapshot(feed.zaps()).is_empty());
  assert!(feed.address().unwrap().starts_with("naddr1"));
  assert!(snap.is_snapshot());
  assert!(snap.address().unwrap().starts_with("nevent1"));
  assert_eq!(snapshot(snap.pointer_stream()), snap.pointer());
  store.add(outboxes(6)).unwrap();
  assert!(matches!(snapshot(snap.pointer_stream()),EventLookup::Event(p) if p.relays.len()==3));
  assert!(matches!(snapshot(feed.pointer_stream()),EventLookup::Address(p) if p.relays.len()==3));
  assert_ne!(snapshot(feed.address_stream()), feed.address());
  assert_eq!(snapshot(home.lineage())[0].event, saved);
  assert!(snapshot(home.snapshots()).is_empty());
  assert_eq!(snapshot(feed.snapshots())[0].event, saved);
  assert!(snapshot(feed.lineage()).is_empty());
  assert_eq!(snap.parent_pointer().unwrap().identifier, "feed");
  assert_eq!(snap.root_pointer().unwrap().kind, 15129);
  assert_eq!(snapshot(snap.parent()).unwrap().event, named);
  assert_eq!(snapshot(snap.upstream()).unwrap().event, named);
  assert_eq!(snapshot(snap.root()).unwrap().event, root);
  let author = cast_user(ALICE, &store).unwrap();
  let apps = snapshot(author.napplets());
  assert_eq!(apps.len(), 2);
  assert_eq!(apps[0].event, named);
  assert_eq!(apps[1].event, root);
  assert_eq!(snapshot(author.napplet()).unwrap().event, root);
}
