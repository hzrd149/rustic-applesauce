use super::*;
use crate::common::helpers as common;
use op::{napplet, nsite};

fn files() -> Vec<NsiteFile> {
  vec![NsiteFile {
    path: "/index.html".into(),
    sha256: "a".repeat(64),
  }]
}

#[tokio::test]
async fn nsite_builds_and_edits_aggregate_in_last_write_order() {
  let mut files = files();
  files.push(NsiteFile {
    path: "/about.html".into(),
    sha256: "b".repeat(64),
  });
  files.push(NsiteFile {
    path: "/index.html".into(),
    sha256: "c".repeat(64),
  });
  let original = from_draft(RootNsiteFactory::create(files.clone()).await.unwrap());
  assert_eq!(original.kind, 15128);
  assert_eq!(common::get_nsite_files(&original), files[1..]);
  assert!(common::is_valid_nsite(&original) && common::verify_nsite_aggregate_hash(&original));
  let modified = from_draft(
    RootNsiteFactory::modify(&original)
      .unwrap()
      .file("/about.html", "d".repeat(64))
      .remove_file("/index.html")
      .title("Updated")
      .aggregate()
      .await
      .unwrap(),
  );
  assert_eq!(
    modified.tags[..2],
    tags![
      ["path", "/about.html", "d".repeat(64)],
      ["title", "Updated"]
    ]
  );
  assert!(common::verify_nsite_aggregate_hash(&modified));
  assert_eq!(original.tags.len(), 3);
  assert_ne!(modified.tags[2], original.tags[2]);
  let mut pointer = address(31990, "view");
  pointer.relays = vec!["javascript:x".into(), "wss://relay.example.com".into()];
  let named = from_draft(
    NamedNsiteFactory::create("blog", files)
      .title("Blog")
      .description("A blog")
      .server("https://cdn")
      .server("https://cdn")
      .source("https://src")
      .app(pointer.clone())
      .await
      .unwrap(),
  );
  assert_eq!(named.kind, 35128);
  assert!(named.content.is_empty());
  assert_eq!(
    named.tags[3..],
    tags![
      ["d", "blog"],
      ["title", "Blog"],
      ["description", "A blog"],
      ["server", "https://cdn"],
      ["source", "https://src"],
      [
        "app",
        format!("31990:{}:view", named.pubkey),
        "wss://relay.example.com/"
      ]
    ]
  );
  assert!(common::is_valid_named_nsite(&named) && common::verify_nsite_aggregate_hash(&named));
  let changed = NamedNsiteFactory::modify(&named)
    .unwrap()
    .title(None)
    .description(None)
    .source(None)
    .remove_server("https://cdn")
    .remove_app(pointer)
    .identifier("new")
    .await
    .unwrap();
  assert_eq!(changed.tags[..3], original.tags);
  assert_eq!(changed.tags[3..], tags![["d", "new"]]);
}

#[tokio::test]
async fn nsite_snapshots_keep_exact_origin_and_hash_and_only_copy_live_sites() {
  let original = from_draft(RootNsiteFactory::create(files()).await.unwrap());
  let mut pointer = address(15128, "");
  pointer.relays = vec!["wss://relay.example.com/".into()];
  let mut copy = from_draft(
    NamedNsiteFactory::copy(&original, "mirror")
      .unwrap()
      .root(Some(pointer.clone().into()))
      .await
      .unwrap(),
  );
  copy.pubkey = "c".repeat(64);
  assert_eq!(common::get_nsite_identifier(&copy), Some("mirror"));
  let derived = from_draft(RootNsiteFactory::copy(&copy).unwrap().await.unwrap());
  assert_eq!(derived.kind, 15128);
  assert_eq!(
    common::get_nsite_parent_pointer(&derived).unwrap().pubkey,
    copy.pubkey
  );
  assert_eq!(
    common::get_nsite_root_pointer(&derived),
    Some(pointer.clone())
  );
  let snapshot = from_draft(
    NsiteSnapshotFactory::create(&derived)
      .unwrap()
      .await
      .unwrap(),
  );
  assert_eq!(snapshot.kind, 5128);
  assert_eq!(common::get_nsite_root_pointer(&snapshot), Some(pointer));
  for site in [&original, &copy, &derived, &snapshot] {
    assert!(common::is_valid_nsite(site) && common::verify_nsite_aggregate_hash(site));
    assert_eq!(site.tags[1], original.tags[1]);
  }
  let refreshed = NsiteSnapshotFactory::modify(&snapshot)
    .unwrap()
    .title("Updated")
    .parent(None)
    .root(None)
    .await
    .unwrap();
  assert_eq!(refreshed.tags[2..], tags![["title", "Updated"]]);
  let bare = from_draft(
    NsiteSnapshotFactory::create(&original)
      .unwrap()
      .await
      .unwrap(),
  );
  assert_eq!(
    bare.tags[2..],
    tags![["a", format!("15128:{}:", original.pubkey)]]
  );
  assert!(RootNsiteFactory::copy(&bare).is_err());
  assert!(NamedNsiteFactory::copy(&bare, "name").is_err());
  assert!(NsiteSnapshotFactory::create(&bare).is_err());
  for e in [&original, &copy, &snapshot, &event(1)] {
    assert_eq!(RootNsiteFactory::modify(e).is_ok(), e.kind == 15128);
    assert_eq!(NamedNsiteFactory::modify(e).is_ok(), e.kind == 35128);
    assert_eq!(NsiteSnapshotFactory::modify(e).is_ok(), e.kind == 5128);
  }
}

#[tokio::test]
async fn nsite_checks_paths_addresses_identifiers_and_removes_duplicate_hashes() {
  let mut draft = RootNsiteFactory::create(files()).await.unwrap();
  assert!(nsite::set_nsite_identifier(&mut draft, "blog").is_err());
  assert!(NamedNsiteFactory::create("Invalid", files()).await.is_err());
  assert!(RootNsiteFactory::create(vec![]).await.is_err());
  assert!(
    RootNsiteFactory::create(vec![NsiteFile::default()])
      .await
      .is_err()
  );
  assert!(nsite::set_nsite_file(&mut draft, "/x.txt", "bad").is_err());
  assert!(nsite::set_nsite_file(&mut draft, "../x", &"a".repeat(64)).is_err());
  assert!(nsite::set_nsite_aggregate_hash(&mut draft, Some("")).is_err());
  assert!(nsite::set_nsite_parent(&mut draft, Some(&"bad".into())).is_err());
  assert!(nsite::set_nsite_root(&mut draft, Some(&address(15128, "bad").into())).is_err());
  assert!(nsite::add_nsite_app(&mut draft, &"bad".into()).is_err());
  assert!(nsite::remove_nsite_app(&mut draft, &address(15128, "").into()).is_err());
  draft.tags.extend(tags![["x", "stale"]]);
  nsite::set_nsite_aggregate_hash(&mut draft, Some(&"d".repeat(64))).unwrap();
  assert_eq!(draft.tags[1..], tags![["x", "d".repeat(64), "aggregate"]]);
  nsite::set_nsite_aggregate_hash(&mut draft, None).unwrap();
  assert_eq!(draft.tags.len(), 1);
  assert!(NsiteSnapshotFactory::create(&from_draft(draft)).is_err());
  assert!(NamedNsiteFactory::copy(&event(1), "invalid").is_err());
}

#[tokio::test]
async fn napplet_builds_and_removes_capabilities_and_replaces_artifacts() {
  let (hash, next) = ("a".repeat(64), "b".repeat(64));
  let named = from_draft(
    NamedNappletFactory::create("feed", &hash, "A feed viewer")
      .title("Feed")
      .archetype("feed")
      .intent("napplet:feed/edit", vec!["filters".into(), "relays".into()])
      .requires("relay")
      .optional("theme")
      .icon(Some(&next), Some("image/png"))
      .server("https://cdn")
      .source("https://src")
      .await
      .unwrap(),
  );
  assert_eq!(named.kind, 35129);
  assert_eq!(named.content, "A feed viewer");
  assert_eq!(
    named.tags,
    tags![
      ["d", "feed"],
      ["x", hash],
      ["title", "Feed"],
      ["z", "feed"],
      ["i", "napplet:feed/edit", "filters", "relays"],
      ["R", "relay"],
      ["O", "theme"],
      ["icon", next, "image/png"],
      ["server", "https://cdn"],
      ["source", "https://src"]
    ]
  );
  let mut modified = NamedNappletFactory::modify(&named)
    .unwrap()
    .artifact(next.clone())
    .remove_archetype("feed")
    .remove_intent("napplet:feed/edit")
    .remove_requires("relay")
    .remove_optional("theme")
    .icon(None, None)
    .remove_server("https://cdn")
    .source(None)
    .title("Feed v2")
    .await
    .unwrap();
  assert_eq!(
    modified.tags,
    tags![["d", "feed"], ["x", next], ["title", "Feed v2"]]
  );
  modified.tags.extend(tags![["x", "stale"]]);
  napplet::set_napplet_artifact_hash(&mut modified, &hash).unwrap();
  assert_eq!(
    modified.tags,
    tags![["d", "feed"], ["x", hash], ["title", "Feed v2"]]
  );
  assert!(napplet::set_napplet_artifact_hash(&mut modified, "bad").is_err());
  assert!(napplet::set_napplet_icon(&mut modified, Some("bad"), None).is_err());
  assert!(napplet::set_napplet_icon(&mut modified, Some(&hash), Some("image/svg+xml")).is_err());
  assert!(napplet::set_napplet_parent(&mut modified, Some(&"bad".into())).is_err());
}

#[tokio::test]
async fn napplet_snapshots_keep_lineage_even_across_successive_snapshots() {
  let hash = "a".repeat(64);
  let root = from_draft(RootNappletFactory::create(&hash, "Root").await.unwrap());
  assert_eq!(root.tags, tags![["x", hash]]);
  let named = from_draft(
    NamedNappletFactory::create("feed", &hash, "Feed")
      .archetype("feed")
      .await
      .unwrap(),
  );
  let mut pointer = address(35129, "feed");
  pointer.relays.push("wss://relay.example.com/".into());
  let modified = from_draft(
    RootNappletFactory::modify(&root)
      .unwrap()
      .parent(Some(pointer.clone().into()))
      .await
      .unwrap(),
  );
  assert_eq!(
    modified.tags[1],
    [
      "a".to_owned(),
      format!("35129:{}:feed", named.pubkey),
      "wss://relay.example.com/".into()
    ]
  );
  assert_eq!(common::get_napplet_parent_pointer(&modified), None);
  let snapshot = from_draft(
    NappletSnapshotFactory::create(&root)
      .unwrap()
      .parent(Some(pointer.clone().into()))
      .await
      .unwrap(),
  );
  assert_eq!(common::get_napplet_parent_pointer(&snapshot), Some(pointer));
  for source in [&root, &named] {
    let first = from_draft(
      NappletSnapshotFactory::create(source)
        .unwrap()
        .await
        .unwrap(),
    );
    let second = from_draft(
      NappletSnapshotFactory::create(&first)
        .unwrap()
        .await
        .unwrap(),
    );
    let parent = address(source.kind, if source.kind == 35129 { "feed" } else { "" });
    assert_eq!(first.tags, second.tags);
    assert_eq!(second.kind, 5129);
    assert_eq!(second.content, source.content);
    assert_eq!(
      common::get_napplet_parent_pointer(&second),
      Some(parent.clone())
    );
    assert_eq!(common::get_napplet_root_pointer(&second), Some(parent));
    assert!(common::is_valid_napplet(&second));
    assert_eq!(
      common::get_napplet_archetypes(source),
      common::get_napplet_archetypes(&second)
    );
    let changed = NappletSnapshotFactory::modify(&second)
      .unwrap()
      .title("Updated")
      .await
      .unwrap();
    assert_eq!(changed.tags.last().unwrap(), &["title", "Updated"]);
    for e in [&root, &named, &second, &event(1)] {
      assert_eq!(RootNappletFactory::modify(e).is_ok(), e.kind == 15129);
      assert_eq!(NamedNappletFactory::modify(e).is_ok(), e.kind == 35129);
      assert_eq!(NappletSnapshotFactory::modify(e).is_ok(), e.kind == 5129);
    }
  }
  assert!(NappletSnapshotFactory::create(&event(1)).is_err());
}

#[tokio::test]
async fn napplet_lineage_can_be_removed_and_root_site_copies_retain_origin() {
  let hash = "a".repeat(64);
  let napplet = RootNappletFactory::create(&hash, "Root")
    .parent(Some(address(15129, "").into()))
    .root(Some(address(15129, "").into()))
    .parent(None)
    .root(None)
    .await
    .unwrap();
  assert_eq!(napplet.tags, tags![["x", hash]]);
  let named = from_draft(NamedNsiteFactory::create("blog", files()).await.unwrap());
  let root = from_draft(RootNsiteFactory::copy(&named).unwrap().await.unwrap());
  assert_eq!(
    common::get_nsite_root_pointer(&root),
    Some(address(35128, "blog"))
  );
}

#[tokio::test]
async fn named_manifests_allow_identifier_changes_while_roots_and_snapshots_have_no_d_tag() {
  let hash = "a".repeat(64);
  let named = NamedNappletFactory::create("a", &hash, "one")
    .identifier("b")
    .await
    .unwrap();
  let site = NamedNsiteFactory::create("a", files())
    .identifier("b")
    .await
    .unwrap();
  let root = RootNappletFactory::create(&hash, "one").await.unwrap();
  let root_site = RootNsiteFactory::create(files()).await.unwrap();
  let snapshot = NappletSnapshotFactory::create(&from_draft(named.clone()))
    .unwrap()
    .await
    .unwrap();
  let snapshot_site = NsiteSnapshotFactory::create(&from_draft(site.clone()))
    .unwrap()
    .await
    .unwrap();
  for changed in [named, site] {
    assert_eq!(
      changed
        .tags
        .iter()
        .filter(|t| op::named(t, "d"))
        .cloned()
        .collect::<Vec<_>>(),
      tags![["d", "b"]]
    );
  }
  for other in [root, root_site, snapshot, snapshot_site] {
    assert!(!other.tags.iter().any(|t| op::named(t, "d")));
  }
}

#[test]
fn public_manifest_and_git_factories_have_distinct_concrete_types() {
  use crate::common::factories as public;
  use std::{any::TypeId, collections::HashSet};
  let manifests = [
    TypeId::of::<public::NamedNappletFactory>(),
    TypeId::of::<public::NamedNsiteFactory>(),
    TypeId::of::<public::NappletHandlersFactory>(),
    TypeId::of::<public::NappletSnapshotFactory>(),
    TypeId::of::<public::NsiteSnapshotFactory>(),
    TypeId::of::<public::RootNappletFactory>(),
    TypeId::of::<public::RootNsiteFactory>(),
  ];
  let git = [
    TypeId::of::<public::GitAppliedStatusFactory>(),
    TypeId::of::<public::GitClosedStatusFactory>(),
    TypeId::of::<public::GitDraftStatusFactory>(),
    TypeId::of::<public::GitIssueFactory>(),
    TypeId::of::<public::GitOpenStatusFactory>(),
    TypeId::of::<public::GitPatchFactory>(),
    TypeId::of::<public::GitPullRequestFactory>(),
    TypeId::of::<public::GitPullRequestUpdateFactory>(),
  ];
  assert_eq!(HashSet::from(manifests).len(), 7);
  assert_eq!(HashSet::from(git).len(), 8);
}

#[test]
fn operation_exports_support_direct_and_namespaced_entry_points() {
  use crate::common::operations as public;
  let mut draft = EventTemplate::default();
  public::set_nsite_title(&mut draft, Some("site"));
  public::add_report_server(&mut draft, "https://media").unwrap();
  public::tag_operations::add_event_bookmark_tag(
    &mut draft.tags,
    &BookmarkTarget::ById(EventPointer::from("id")),
  )
  .unwrap();
  assert_eq!(
    draft.tags,
    tags![["title", "site"], ["server", "https://media"], ["e", "id"]]
  );
}
