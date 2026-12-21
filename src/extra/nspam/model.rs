use super::features::{NSPAM_FEATURE_COUNT, NspamFeatures};
use std::io::{Cursor, Read};
use zip::ZipArchive;

pub const NSPAM_MODEL_VERSION: &str = "v2.4";
pub const NSPAM_MODEL_URL: &str =
  "https://huggingface.co/barrydeen/nspam/resolve/29f76c80010554f64ef385608b20aad50ea0498e/v2.4";
const MODEL_LIMIT: usize = 32 * 1024 * 1024;
const TABLE_LIMIT: usize = 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum NspamError {
  #[error("nspam requires a binary LightGBM model")]
  Objective,
  #[error("nspam needs {NSPAM_FEATURE_COUNT} features")]
  Features,
  #[error("malformed or unsupported nspam decision tree")]
  Tree,
  #[error("invalid nspam calibration")]
  Calibration,
  #[error("nspam only scores kind 1 replies")]
  NoReplies,
  #[error("nspam scores one author at a time")]
  MixedAuthors,
  #[error("nspam file exceeds size limit")]
  Oversized,
  #[error(transparent)]
  Download(#[from] reqwest::Error),
  #[error(transparent)]
  Encoding(#[from] std::str::Utf8Error),
  #[error(transparent)]
  Archive(#[from] zip::result::ZipError),
  #[error(transparent)]
  Io(#[from] std::io::Error),
}

#[derive(Clone, Debug)]
struct Tree {
  features: Vec<usize>,
  thresholds: Vec<f64>,
  left: Vec<i32>,
  right: Vec<i32>,
  values: Vec<f64>,
}

#[derive(Clone, Debug, Default)]
pub struct NspamModelArrays {
  pub roots: Vec<usize>,
  pub feature: Vec<usize>,
  pub threshold: Vec<f64>,
  pub left: Vec<i32>,
  pub right: Vec<i32>,
  pub leaf_offset: Vec<usize>,
  pub leaf_value: Vec<f64>,
  pub bias: f64,
  pub calib_x: Vec<f64>,
  pub calib_y: Vec<f64>,
}

#[derive(Clone, Debug)]
pub struct NspamModel {
  arrays: NspamModelArrays,
  calibration: Vec<(f64, f64)>,
}

// Expose the same flat arrays as the TypeScript predictor while preserving the
// validated child indexes, leaf offsets and calibration order.
impl std::ops::Deref for NspamModel {
  type Target = NspamModelArrays;
  fn deref(&self) -> &Self::Target {
    &self.arrays
  }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NspamScore {
  pub raw: f64,
  pub score: f64,
}

fn field<'a>(block: &'a str, key: &str) -> Option<&'a str> {
  block.lines().find_map(|line| line.strip_prefix(key))
}

fn numbers<T: std::str::FromStr>(block: &str, key: &str) -> Result<Vec<T>, NspamError> {
  field(block, key)
    .unwrap_or_default()
    .split_ascii_whitespace()
    .map(|part| part.parse().map_err(|_| NspamError::Tree))
    .collect()
}

fn parse_tree(block: &str) -> Result<Tree, NspamError> {
  let tree = Tree {
    features: numbers(block, "split_feature=")?,
    thresholds: numbers(block, "threshold=")?,
    left: numbers(block, "left_child=")?,
    right: numbers(block, "right_child=")?,
    values: numbers(block, "leaf_value=")?,
  };
  let n = tree.features.len();
  if tree.values.len() != n + 1
    || tree.thresholds.len() != n
    || tree.left.len() != n
    || tree.right.len() != n
    || tree.features.iter().any(|&i| i >= NSPAM_FEATURE_COUNT)
    || tree
      .thresholds
      .iter()
      .chain(&tree.values)
      .any(|x| !x.is_finite())
    || numbers::<u32>(block, "decision_type=")?
      .iter()
      .any(|&x| x & !2 != 0)
  {
    return Err(NspamError::Tree);
  }
  // LightGBM appends splits, so child nodes always follow their parent.
  // Validate this once to rule out cycles and out-of-bounds leaves during inference.
  for children in [&tree.left, &tree.right] {
    for (node, &child) in children.iter().enumerate() {
      if child < 0 {
        if !child as usize >= tree.values.len() {
          return Err(NspamError::Tree);
        }
      } else if child as usize <= node || child as usize >= n {
        return Err(NspamError::Tree);
      }
    }
  }
  Ok(tree)
}

impl NspamModel {
  pub fn from_text(text: &str, calib_x: &[f64], calib_y: &[f64]) -> Result<Self, NspamError> {
    let arrays = parse_lightgbm(text)?;
    Self::calibrate(arrays, calib_x, calib_y)
  }

  fn calibrate(mut arrays: NspamModelArrays, x: &[f64], y: &[f64]) -> Result<Self, NspamError> {
    if x.is_empty()
      || x.len() != y.len()
      || x.windows(2).any(|p| p[0] >= p[1])
      || x.iter().chain(y).any(|v| !v.is_finite())
    {
      return Err(NspamError::Calibration);
    }
    arrays.calib_x = x.to_vec();
    arrays.calib_y = y.to_vec();
    Ok(Self {
      arrays,
      calibration: x.iter().copied().zip(y.iter().copied()).collect(),
    })
  }

  pub fn calibration(&self) -> &[(f64, f64)] {
    &self.calibration
  }
}

fn parse_lightgbm(text: &str) -> Result<NspamModelArrays, NspamError> {
  if field(text, "objective=") != Some("binary sigmoid:1") {
    return Err(NspamError::Objective);
  }
  if field(text, "max_feature_idx=").and_then(|v| v.parse().ok()) != Some(NSPAM_FEATURE_COUNT - 1) {
    return Err(NspamError::Features);
  }
  let mut arrays = NspamModelArrays::default();
  for block in text.split("\nTree=").skip(1) {
    let tree = parse_tree(block)?;
    if tree.features.is_empty() {
      arrays.bias += tree.values[0];
    } else {
      arrays.roots.push(arrays.feature.len());
      arrays.leaf_offset.push(arrays.leaf_value.len());
      arrays.feature.extend(tree.features);
      arrays.threshold.extend(tree.thresholds);
      arrays.left.extend(tree.left);
      arrays.right.extend(tree.right);
      arrays.leaf_value.extend(tree.values);
    }
  }
  Ok(arrays)
}

pub fn predict_nspam(model: &NspamModel, features: &NspamFeatures) -> NspamScore {
  let mut margin = model.bias;
  for (&root, &leaf_offset) in model.roots.iter().zip(&model.leaf_offset) {
    let mut node = root;
    loop {
      let value = features
        .get(&model.feature[node])
        .copied()
        .unwrap_or_default();
      let next = if value <= model.threshold[node] {
        model.left[node]
      } else {
        model.right[node]
      };
      if next < 0 {
        margin += model.leaf_value[leaf_offset + !next as usize];
        break;
      }
      node = root + next as usize;
    }
  }
  let raw = 1. / (1. + (-margin).exp());
  let table = &model.calibration;
  let hi = table.partition_point(|&(x, _)| x < raw);
  let score = if hi == 0 {
    table[0].1
  } else if hi == table.len() {
    table[hi - 1].1
  } else {
    let (x0, y0) = table[hi - 1];
    let (x1, y1) = table[hi];
    y0 + (raw - x0) / (x1 - x0) * (y1 - y0)
  };
  NspamScore {
    raw,
    score: score.clamp(0., 1.),
  }
}

fn decode_array(data: &[u8]) -> Result<Vec<f64>, NspamError> {
  if !data.starts_with(b"\x93NUMPY\x01\x00") || data.len() < 10 {
    return Err(NspamError::Calibration);
  }
  let end = 10 + u16::from_le_bytes([data[8], data[9]]) as usize;
  let header = std::str::from_utf8(data.get(10..end).ok_or(NspamError::Calibration)?)?;
  let body = &data[end..];
  if header.contains("'descr': '<f4'") && body.len().is_multiple_of(4) {
    Ok(
      body
        .as_chunks::<4>()
        .0
        .iter()
        .map(|bytes| f32::from_le_bytes(*bytes) as f64)
        .collect(),
    )
  } else if header.contains("'descr': '<f8'") && body.len().is_multiple_of(8) {
    Ok(
      body
        .as_chunks::<8>()
        .0
        .iter()
        .map(|bytes| f64::from_le_bytes(*bytes))
        .collect(),
    )
  } else {
    Err(NspamError::Calibration)
  }
}

pub fn parse_nspam_model(text: &str, calibration: &[u8]) -> Result<NspamModel, NspamError> {
  let arrays = parse_lightgbm(text)?;
  let mut archive = ZipArchive::new(Cursor::new(calibration))?;
  let mut read = |name| -> Result<Vec<f64>, NspamError> {
    let mut data = Vec::new();
    archive
      .by_name(name)?
      .take(TABLE_LIMIT as u64 + 1)
      .read_to_end(&mut data)?;
    if data.len() > TABLE_LIMIT {
      return Err(NspamError::Oversized);
    }
    decode_array(&data)
  };
  NspamModel::calibrate(arrays, &read("calib_x.npy")?, &read("calib_y.npy")?)
}

pub(super) async fn download(
  client: &reqwest::Client,
  url: String,
  limit: usize,
) -> Result<Vec<u8>, NspamError> {
  let mut response = client.get(url).send().await?.error_for_status()?;
  let mut data = Vec::new();
  while let Some(bytes) = response.chunk().await? {
    if data.len() + bytes.len() > limit {
      return Err(NspamError::Oversized);
    }
    data.extend_from_slice(&bytes);
  }
  Ok(data)
}

pub async fn load_nspam_model(url: Option<&str>) -> Result<NspamModel, NspamError> {
  let builder = reqwest::Client::builder().timeout(std::time::Duration::from_secs(60));
  load_nspam_model_with(builder, url.unwrap_or(NSPAM_MODEL_URL)).await
}

pub async fn load_nspam_model_with(
  builder: reqwest::ClientBuilder,
  url: &str,
) -> Result<NspamModel, NspamError> {
  let base = url.trim_end_matches('/');
  let client = builder.build()?;
  let (text, calibration) = tokio::try_join!(
    download(&client, format!("{base}/model.txt"), MODEL_LIMIT),
    download(&client, format!("{base}/calibration.npz"), 2 * TABLE_LIMIT)
  )?;
  parse_nspam_model(std::str::from_utf8(&text)?, &calibration)
}
