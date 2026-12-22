use super::*;

#[test]
fn report_casts_resolve_targets_blobs_and_authors_and_react_to_valid_changes() {
  let first = text(event(1, 1, &[]), "first");
  let second = by(text(event(2, 1, &[]), "second"), BOB);
  let store = seeded(&[&first]);
  let note = Note::new(first.clone(), &store).unwrap();
  let incoming = probe(note.reports());
  let about_bob = probe(cast_user(BOB, &store).unwrap().reports());
  let from_alice = probe(cast_user(ALICE, &store).unwrap().reports_sent());
  assert!(incoming.last().is_empty());
  store
    .add(event(3, 1984, &[&["e", &first.id], &["p", BOB]]))
    .unwrap();
  assert!(incoming.last().is_empty());
  assert!(about_bob.last().is_empty());
  assert!(from_alice.last().is_empty());
  let event = text(
    event(
      4,
      1984,
      &[
        &["p", BOB, "spam"],
        &["e", &first.id, "illegal"],
        &["e", &second.id],
        &["x", CAROL, "malware"],
        &["server", "https://example.com/file.jpg"],
      ],
    ),
    " explanation ",
  );
  store
    .add_from(event.clone(), "wss://reports.test/")
    .unwrap();
  let report = Report::new(event, &store).unwrap();
  assert_eq!(report.targets().len(), 3);
  assert_eq!(report.reason(), Some(h::ReportReason::Illegal));
  assert_eq!(report.comment().as_deref(), Some("explanation"));
  assert!(report.is_blob_report());
  assert!(report.is_event_report());
  assert!(!report.is_user_report());
  assert!(matches!(report.reported(), Some(h::Reported::Event(_))));
  assert_eq!(report.reported_users()[0].pubkey(), BOB);
  assert_eq!(report.reported_user().unwrap().pubkey(), BOB);
  assert_eq!(report.reported_pubkey().as_deref(), Some(BOB));
  assert_eq!(report.reported_event_id().as_ref(), Some(&first.id));
  assert_eq!(report.blobs().unwrap(), [CAROL]);
  assert_eq!(report.servers(), ["https://example.com/file.jpg"]);
  let pointers = report.reported_event_pointers();
  assert_eq!(pointers.len(), 2);
  assert_eq!(pointers[1].relays, ["wss://reports.test/"]);
  assert_eq!(snapshot(report.reported_event()), Some(first.clone()));
  let all = probe(report.reported_events());
  assert_eq!(all.last(), [Some(first.clone()), None]);
  store.add(second.clone()).unwrap();
  assert_eq!(all.last(), [Some(first), Some(second)]);
  assert_eq!(incoming.last(), std::slice::from_ref(&report));
  assert_eq!(about_bob.last(), incoming.last());
  assert_eq!(from_alice.last(), incoming.last());
  assert!(store.remove(report.id()));
  assert!(incoming.last().is_empty());
  assert!(about_bob.last().is_empty());
  assert!(from_alice.last().is_empty());
}

#[test]
fn profile_only_reports_have_no_event_pointers_and_invalid_reports_are_rejected() {
  let store = seeded(&[]);
  let report = cast_event::<Report>(event(1, 1984, &[&["p", BOB, "spam"]]), &store).unwrap();
  assert!(report.is_user_report());
  assert!(!report.is_event_report());
  assert!(!report.is_blob_report());
  assert!(report.reported_event_pointers().is_empty());
  assert_eq!(report.reported_event_id(), None);
  assert_eq!(snapshot(report.reported_event()), None);
  assert!(snapshot(report.reported_events()).is_empty());
  assert_eq!(report.blobs(), None);
  assert_eq!(report.reported_pubkey().as_deref(), Some(BOB));
  assert_eq!(report.reason(), Some(h::ReportReason::Spam));
  assert_eq!(report.comment(), None);
  assert!(Report::new(event(2, 1984, &[&["p", "", "spam"]]), &store).is_err());
  assert!(Report::new(event(3, 1, &[]), &store).is_err());
}

#[test]
fn relay_monitors_follow_only_their_own_measurements_for_the_selected_url() {
  let store = seeded(&[]);
  let monitor = cast_event::<RelayMonitor>(
    event(
      1,
      10166,
      &[
        &["frequency", "900"],
        &["timeout", "5000", "read"],
        &["c", "open"],
        &["c", "read"],
        &["g", "abc"],
      ],
    ),
    &store,
  )
  .unwrap();
  assert_eq!(monitor.frequency(), Some(900));
  assert_eq!(monitor.checks(), ["open", "read"]);
  assert_eq!(monitor.geohash(), Some("abc"));
  assert_eq!(
    monitor.timeouts(),
    [h::MonitorTimeout {
      test: Some("read".into()),
      timeout: 5000
    }]
  );
  let url = "wss://relay.test/";
  let status = probe(monitor.relay_status(url));
  assert_eq!(status.last(), None);
  store.add(by(event(2, 30166, &[&["d", url]]), BOB)).unwrap();
  store
    .add(event(3, 30166, &[&["d", "wss://other.test/"]]))
    .unwrap();
  assert_eq!(status.last(), None);
  store
    .add(event(
      4,
      30166,
      &[
        &["d", url],
        &["n", "clearnet"],
        &["T", "public"],
        &["W", "search"],
        &["N", "01"],
        &["N", "50"],
        &["R", "auth"],
        &["t", "nostr"],
        &["k", "1"],
        &["g", "def"],
        &["g", "de"],
        &["rtt-open", "10"],
        &["rtt-read", "11"],
        &["rtt-write", "12"],
      ],
    ))
    .unwrap();
  let discovery = status.last().unwrap();
  assert_eq!(discovery.url(), Some(url));
  assert_eq!(discovery.network_type(), Some("clearnet"));
  assert_eq!(discovery.types(), ["public"]);
  assert_eq!(discovery.attributes(), ["search"]);
  assert_eq!(discovery.supported_nips(), ["01", "50"]);
  assert_eq!(discovery.requirements(), ["auth"]);
  assert_eq!(discovery.topics(), ["nostr"]);
  assert_eq!(discovery.accepted_kinds(), ["1"]);
  assert_eq!(discovery.geohash(), Some("def"));
  assert_eq!(discovery.geohashes(), ["def", "de"]);
  assert_eq!(discovery.rtt_open(), Some(10));
  assert_eq!(discovery.rtt_read(), Some(11));
  assert_eq!(discovery.rtt_write(), Some(12));
  store.add(event(5, 30166, &[&["d", url]])).unwrap();
  assert_eq!(status.last().unwrap().rtt_open(), None);
}
