use super::*;
use crate::rx;
use futures_util::StreamExt;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::io::{Cursor, Write};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zip::{ZipWriter, write::SimpleFileOptions};

const HEADER: &str = "objective=binary sigmoid:1\nmax_feature_idx=262166\n";
const MODEL: &str = "objective=binary sigmoid:1\nmax_feature_idx=262166\nTree=0
split_feature=262161
threshold=2.5
decision_type=2
left_child=-1
right_child=-2
leaf_value=-5 5";
const CALIBRATION: &[u8] = include_bytes!("fixtures/calibration.npz");

#[derive(Deserialize)]
struct Vector {
  notes: Vec<NspamNote>,
  hashed: String,
  dense: [f64; 23],
  raw: f64,
  score: f64,
}

#[test]
fn sparse_and_dense_blocks_match_nspam_v24() {
  // Keep the synthetic Unicode cases available offline. CI checks the full
  // corpus without republishing the text of the original posts.
  let vectors: Vec<Vector> = if let Some(path) = std::env::var_os("NSPAM_VECTORS") {
    #[derive(Deserialize)]
    struct Corpus {
      bundles: Vec<Vector>,
    }
    let data = std::fs::read(path).unwrap();
    let corpus: Corpus = serde_json::from_slice(&data).unwrap();
    assert_eq!(corpus.bundles.len(), 58);
    corpus.bundles
  } else {
    serde_json::from_str(include_str!("fixtures/unicode-v2.4.json")).unwrap()
  };
  // Use the same optional 9 MB pinned bundle as the upstream Vitest suite.
  let model = std::env::var_os("NSPAM_MODEL_DIR").map(|directory| {
    let text = std::fs::read_to_string(std::path::Path::new(&directory).join("model.txt")).unwrap();
    parse_nspam_model(&text, CALIBRATION).unwrap()
  });
  for v in vectors {
    let mut features = extract_nspam_features(&v.notes);
    if let Some(model) = &model {
      let actual = predict_nspam(model, &features);
      assert!((actual.raw - v.raw).abs() < 5e-10);
      assert!((actual.score - v.score).abs() < 5e-10);
    }
    features.sort_unstable_keys();
    let hashed = features
      .iter()
      .filter(|&(&i, &v)| i < NSPAM_HASH_BUCKETS * 2 && v != 0.)
      .map(|(i, v)| format!("{i}:{v}"))
      .collect::<Vec<_>>()
      .join("\n");
    assert_eq!(hex::encode(Sha256::digest(hashed)), v.hashed);
    for (i, expected) in v.dense.iter().enumerate() {
      let actual = features
        .get(&(NSPAM_HASH_BUCKETS * 2 + i))
        .copied()
        .unwrap_or_default();
      assert_eq!(actual as f32, *expected as f32);
    }
  }
  assert!(extract_nspam_features(&[]).is_empty());
  let empty = extract_nspam_features(&[NspamNote::default(), NspamNote::default()]);
  assert_eq!(empty.len(), 1);
}

fn reply(pubkey: &str, stamp: u64) -> Event {
  Event {
    kind: 1,
    id: stamp.to_string(),
    pubkey: pubkey.to_owned(),
    created_at: stamp,
    tags: vec![vec!["e".into(), "root".into()]],
    content: "gm".into(),
    sig: String::new(),
  }
}

fn model() -> NspamModel {
  NspamModel::from_text(MODEL, &[0., 1.], &[0., 1.]).unwrap()
}

#[tokio::test]
async fn classifier_scores_maintain_a_bounded_bundle_and_filter_with_full_timeline_evidence() {
  let classifier = NspamClassifier::new(model());
  assert_eq!(classifier.threshold, 0.5);
  assert_eq!(NSPAM_MAX_BUNDLE, 10);
  let mut note = reply("bot", 0);
  note.tags.clear();
  assert!(!classifier.add(&note));
  assert!(!classifier.is_spam(&note));
  assert!(matches!(
    classifier.score(std::slice::from_ref(&note)),
    Err(NspamError::NoReplies)
  ));
  assert!(matches!(
    classifier.score(&[reply("bot", 1), reply("human", 2)]),
    Err(NspamError::MixedAuthors)
  ));
  let events = vec![
    reply("bot", 1),
    reply("human", 2),
    reply("bot", 3),
    reply("bot", 4),
    note,
  ];
  let timeline = rx::cold(move || futures_util::stream::iter([events.clone()]));
  let mut filtered = rx::latest(filter_spam(timeline, classifier.clone()));
  let visible = filtered.next().await.unwrap();
  assert_eq!(visible.len(), 2);
  assert_eq!(visible[0].pubkey, "human");
  assert_eq!(visible[1].pubkey, "bot");
  assert!(classifier.get_score("bot").unwrap().score > 0.99);
  assert!(!classifier.add(&reply("bot", 1)));
  assert!(
    classifier
      .score(&[reply("bot", 3), reply("bot", 1)])
      .unwrap()
      .score
      < 0.01
  );
  let limited = NspamClassifier::with_options(
    model(),
    NspamClassifierOptions {
      max_authors: NonZeroUsize::MIN,
      ..Default::default()
    },
  );
  assert!(limited.add(&reply("a", 1)));
  for i in 1..=NSPAM_MAX_BUNDLE {
    assert!(limited.add(&reply("b", i as u64)));
  }
  assert!(!limited.add(&reply("b", 0)));
  assert!(limited.get_score("a").is_none());
}

#[test]
fn lightgbm_handles_nested_nodes_bias_and_calibration_clamping() {
  assert_eq!(NSPAM_MODEL_VERSION, "v2.4");
  assert!(NSPAM_MODEL_URL.ends_with(NSPAM_MODEL_VERSION));
  assert_eq!(NSPAM_FEATURE_COUNT, 262167);
  let model = parse_nspam_model(HEADER, CALIBRATION).unwrap();
  assert_eq!(model.calibration().len(), 4);
  let text = format!(
    "{HEADER}Tree=0\nleaf_value=1\nTree=1
split_feature=0 1
threshold=0 0
left_child=1 -1
right_child=-3 -2
leaf_value=-11 -1 9"
  );
  let tree = NspamModel::from_text(&text, &[0.2, 0.8], &[-0.2, 1.2]).unwrap();
  let features = NspamFeatures::new();
  assert_eq!(predict_nspam(&tree, &features).score, 0.);
  assert_eq!(
    predict_nspam(&tree, &NspamFeatures::from([(0, 1.)])).score,
    1.
  );
  assert!((predict_nspam(&tree, &NspamFeatures::from([(1, 1.)])).score - 0.5).abs() < 1e-10);
}

#[test]
fn invalid_features_splits_cycles_and_missing_calibration_are_rejected() {
  assert!(matches!(
    parse_nspam_model("", &[]),
    Err(NspamError::Objective)
  ));
  assert!(matches!(
    parse_nspam_model(&HEADER.replace("262166", "1"), &[]),
    Err(NspamError::Features)
  ));
  for text in ["left_child=0", "left_child=-3", "left_child=broken"] {
    assert!(matches!(
      parse_nspam_model(&MODEL.replace("left_child=-1", text), &[]),
      Err(NspamError::Tree)
    ));
  }
  assert!(matches!(
    parse_nspam_model(&MODEL.replace("decision_type=2", "decision_type=4"), &[]),
    Err(NspamError::Tree)
  ));
  assert!(matches!(
    NspamModel::from_text(MODEL, &[0., 0.], &[1., 2.]),
    Err(NspamError::Calibration)
  ));
  assert!(matches!(
    parse_nspam_model(HEADER, &[]),
    Err(NspamError::Archive(_))
  ));
}

fn packed(x: &[u8]) -> Vec<u8> {
  let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
  for name in ["calib_x.npy", "calib_y.npy"] {
    zip.start_file(name, SimpleFileOptions::default()).unwrap();
    zip.write_all(x).unwrap();
  }
  zip.finish().unwrap().into_inner()
}

#[test]
fn float64_knots_and_malformed_numpy_entries() {
  let mut npy = b"\x93NUMPY\x01\x00\x10\x00{'descr': '<f8'}".to_vec();
  npy.extend(0.25f64.to_le_bytes());
  let model = parse_nspam_model(HEADER, &packed(&npy)).unwrap();
  assert_eq!(model.calibration(), &[(0.25, 0.25)]);
  npy.pop();
  assert!(matches!(
    parse_nspam_model(HEADER, &packed(&npy)),
    Err(NspamError::Calibration)
  ));
  assert!(matches!(
    parse_nspam_model(HEADER, &packed(b"bad")),
    Err(NspamError::Calibration)
  ));
  assert!(matches!(
    parse_nspam_model(HEADER, &packed(&vec![0; 1024 * 1024 + 1])),
    Err(NspamError::Oversized)
  ));
}

#[tokio::test]
async fn model_loader_fetches_both_files_and_rejects_http_errors() {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("http://{}/", listener.local_addr().unwrap());
  let server = tokio::spawn(async move {
    for _ in 0..6 {
      let (mut socket, _) = listener.accept().await.unwrap();
      let mut request = [0; 1024];
      let n = socket.read(&mut request).await.unwrap();
      let line = std::str::from_utf8(&request[..n]).unwrap();
      let (status, data) = if line.starts_with("GET /model.txt ") {
        ("200 OK", MODEL.as_bytes())
      } else if line.starts_with("GET /invalid/model.txt ") {
        ("200 OK", &[255][..])
      } else if line.starts_with("GET /invalid/calibration.npz ") {
        ("200 OK", CALIBRATION)
      } else if line.starts_with("GET /truncated ") {
        socket
          .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 5\r\n\r\nx")
          .await
          .unwrap();
        continue;
      } else if line.starts_with("GET /calibration.npz ") {
        ("200 OK", CALIBRATION)
      } else {
        ("404 Not Found", &[][..])
      };
      socket
        .write_all(
          format!(
            "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            data.len()
          )
          .as_bytes(),
        )
        .await
        .unwrap();
      socket.write_all(data).await.unwrap();
    }
  });
  let classifier = NspamClassifier::load(Some(&url), Default::default())
    .await
    .unwrap();
  assert_eq!(classifier.model().calibration().len(), 4);
  assert!(matches!(
    load_nspam_model(Some(&format!("{url}invalid"))).await,
    Err(NspamError::Encoding(_))
  ));
  let http = reqwest::Client::new();
  assert!(matches!(
    super::model::download(&http, format!("{url}truncated"), 10).await,
    Err(NspamError::Download(_))
  ));
  assert!(matches!(
    super::model::download(&http, format!("{url}model.txt"), 1).await,
    Err(NspamError::Oversized)
  ));
  server.await.unwrap();
  assert!(
    NspamClassifier::load(Some("not a url"), Default::default())
      .await
      .is_err()
  );
  assert!(
    load_nspam_model_with(reqwest::Client::builder().user_agent("bad\nheader"), &url)
      .await
      .is_err()
  );
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("http://{}/bad", listener.local_addr().unwrap());
  let server = tokio::spawn(async move {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = [0; 1024];
    let _ = socket.read(&mut request).await.unwrap();
    socket
      .write_all(b"HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
      .await
      .unwrap();
  });
  assert!(matches!(super::model::download(&http, url, 100).await,
    Err(NspamError::Download(e)) if e.status() == Some(reqwest::StatusCode::NOT_FOUND)
  ));
  server.await.unwrap();
}

#[test]
fn rejects_bad_tree_fields_missing_knots_and_corrupt_archives() {
  for input in [
    "split_feature",
    "threshold",
    "decision_type",
    "left_child",
    "right_child",
    "leaf_value",
  ] {
    let bad = MODEL.replace(&format!("{input}="), &format!("{input}=xx"));
    assert!(matches!(
      NspamModel::from_text(&bad, &[0.], &[0.]),
      Err(NspamError::Tree)
    ));
  }
  for npy in [
    &b"\x93NUMPY\x01\x00\x02\x00"[..],
    &b"\x93NUMPY\x01\x00\x01\x00\xff"[..],
  ] {
    assert!(parse_nspam_model(HEADER, &packed(npy)).is_err());
  }
  let mut missing = ZipWriter::new(Cursor::new(Vec::new()));
  missing
    .start_file("calib_x.npy", SimpleFileOptions::default())
    .unwrap();
  missing
    .write_all(b"\x93NUMPY\x01\x00\x10\x00{'descr': '<f8'}")
    .unwrap();
  missing.write_all(&1f64.to_le_bytes()).unwrap();
  let bytes = missing.finish().unwrap().into_inner();
  assert!(matches!(
    parse_nspam_model(HEADER, &bytes),
    Err(NspamError::Archive(_))
  ));
  let mut corrupt = packed(b"invalid");
  let offset = 30 + "calib_x.npy".len() + u16::from_le_bytes([corrupt[28], corrupt[29]]) as usize;
  corrupt[offset] ^= 0x7f;
  assert!(matches!(
    parse_nspam_model(HEADER, &corrupt),
    Err(NspamError::Io(_))
  ));
}

#[test]
fn signed_unicode_ngram_buckets_keep_js_insertion_order() {
  let mut features = NspamFeatures::new();
  for i in 0..300usize {
    for j in 0..20 {
      let units: Vec<_> = (0..(i + j) % 40)
        .map(|k| (i * 2347 + j * 831 + k * 173) as u16)
        .collect();
      super::features::hash_gram(
        &mut features,
        NSPAM_HASH_BUCKETS,
        &String::from_utf16_lossy(&units),
      );
    }
  }
  let pairs = features
    .into_iter()
    .map(|(i, v)| (i, v as i64))
    .collect::<Vec<_>>();
  assert_eq!(
    hex::encode(Sha256::digest(serde_json::to_vec(&pairs).unwrap())),
    "4eceae7da0dd8bbb44dbaef03580c6eacb50bcc67668d6a6ce9cba344c1b20c0"
  );
}

#[test]
fn flat_nspam_arrays_match_the_typescript_predictor_across_tree_boundaries() {
  let text = format!(
    "{MODEL}\nTree=1
leaf_value=0.25
Tree=2
split_feature=0 13
threshold=0 1.5
left_child=1 -1
right_child=-3 -2
leaf_value=-3 5 7"
  );
  let tree = NspamModel::from_text(&text, &[0., 0.75, 1.], &[0.1, 0.6, 0.9]).unwrap();
  assert_eq!(tree.roots, [0, 1]);
  assert_eq!(tree.feature, [262161, 0, 13]);
  assert_eq!(tree.threshold, [2.5, 0., 1.5]);
  assert_eq!(tree.left, [-1, 1, -1]);
  assert_eq!(tree.right, [-2, -3, -2]);
  assert_eq!(tree.leaf_offset, [0, 2]);
  assert_eq!(tree.leaf_value, [-5., 5., -3., 5., 7.]);
  assert_eq!(tree.bias, 0.25);
  assert_eq!(tree.calib_x, [0., 0.75, 1.]);
  assert_eq!(tree.calib_y, [0.1, 0.6, 0.9]);
  let predicted = predict_nspam(&tree, &NspamFeatures::from([(13, 2.)]));
  assert!((predicted.raw - 0.5621765008857981).abs() < 1e-14);
  assert!((predicted.score - 0.47478433392386543).abs() < 1e-14);
}
