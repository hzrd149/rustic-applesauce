use crate::Event;
use caseless::default_case_fold_str;
use indexmap::IndexMap;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use unicode_normalization::UnicodeNormalization;

pub const NSPAM_HASH_BUCKETS: usize = 131_072;
pub const NSPAM_FEATURE_COUNT: usize = NSPAM_HASH_BUCKETS * 2 + 23;
pub type NspamFeatures = IndexMap<usize, f64>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NspamNote {
  pub content: String,
  pub tags: Vec<Vec<String>>,
  pub created_at: u64,
}

impl From<&Event> for NspamNote {
  fn from(event: &Event) -> Self {
    Self {
      content: event.content.clone(),
      tags: event.tags.clone(),
      created_at: event.created_at,
    }
  }
}

macro_rules! patterns {
  ($($name:ident = $expr:literal;)*) => {$(
    static $name: LazyLock<Regex> = LazyLock::new(|| Regex::new($expr).expect("static nspam regex"));
  )*};
}

patterns! {
  INVISIBLE = r"[\u180e\u200b-\u200f\u202a-\u202e\u2060-\u2064\u2066-\u2069\ufeff]";
  WHITESPACE = r"\s+";
  URL = r"(?i)https?://([^\s/]+)(/\S*)?";
  HOST = r"(?i)https?://([^\s/]+)";
  MENTION = r"(?i)\b(?:nostr:)?(?:npub1|note1|nprofile1|nevent1|naddr1)[0-9a-z]+";
  HASHTAG = r"#\w+";
  TOKEN = r"\S+";
  EMOJI = r"[\p{Emoji_Presentation}\p{Extended_Pictographic}]";
  WORD = r"[\p{L}\p{N}_]{2,}";
  GROUP_TOKEN = r"\p{L}[\p{L}\p{M}\p{N}_]*|\p{N}+|https?://\S+|[#@]\w+";
  UPPER = r"\p{Lu}";
  LETTER = r"\p{L}";
  NUMBER = r"\p{N}";
  PUNCTUATION = r"\p{P}";
}

fn python_space(c: char) -> bool {
  c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

// sklearn's HashingVectorizer uses the signed 32-bit Murmur3 variant with seed zero.
fn murmur3(data: &[u8]) -> i32 {
  fn mix(value: u32) -> u32 {
    value
      .wrapping_mul(0xcc9e2d51)
      .rotate_left(15)
      .wrapping_mul(0x1b873593)
  }
  let mut h = 0u32;
  let (blocks, remainder) = data.as_chunks::<4>();
  for block in blocks {
    h ^= mix(u32::from_le_bytes(*block));
    h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
  }
  let mut tail = [0; 4];
  tail[..remainder.len()].copy_from_slice(remainder);
  h ^= mix(u32::from_le_bytes(tail)) ^ data.len() as u32;
  h = (h ^ (h >> 16)).wrapping_mul(0x85ebca6b);
  h = (h ^ (h >> 13)).wrapping_mul(0xc2b2ae35);
  (h ^ (h >> 16)) as i32
}

pub(super) fn hash_gram(features: &mut NspamFeatures, offset: usize, gram: &str) {
  let hash = murmur3(gram.as_bytes());
  let index = offset + hash.unsigned_abs() as usize % NSPAM_HASH_BUCKETS;
  *features.entry(index).or_default() += if hash < 0 { -1.0 } else { 1.0 };
}

fn char_grams(features: &mut NspamFeatures, content: &str) {
  let mut gram = String::with_capacity(20);
  for word in content.split(python_space).filter(|word| !word.is_empty()) {
    let chars: Vec<_> = format!(" {word} ").chars().collect();
    for size in 3..=5 {
      for window in chars.windows(size) {
        gram.clear();
        gram.extend(window);
        hash_gram(features, 0, &gram);
      }
      if size == chars.len() {
        break;
      }
    }
  }
}

fn word_grams(features: &mut NspamFeatures, content: &str) {
  let words: Vec<_> = WORD.find_iter(content).map(|m| m.as_str()).collect();
  for word in &words {
    hash_gram(features, NSPAM_HASH_BUCKETS, word);
  }
  for pair in words.windows(2) {
    hash_gram(features, NSPAM_HASH_BUCKETS, &pair.join(" "));
  }
}

fn ratio(numerator: usize, denominator: usize) -> f64 {
  numerator as f64 / denominator.max(1) as f64
}

fn structure(note: &NspamNote) -> [f64; 17] {
  let text = &note.content;
  let count = |regex: &Regex| regex.find_iter(text).count();
  let length = text.chars().count();
  let emoji = count(&EMOJI);
  let hosts: Vec<_> = HOST
    .captures_iter(text)
    .map(|c| c[1].to_lowercase())
    .collect();
  let mut tags = [0.; 4];
  for tag in note.tags.iter().filter_map(|t| t.first()) {
    let i = match tag.as_str() {
      "p" => 0,
      "e" => 1,
      "t" => 2,
      _ => 3,
    };
    tags[i] += 1.;
  }
  [
    length as f64,
    count(&TOKEN) as f64,
    hosts.len() as f64,
    hosts.into_iter().collect::<HashSet<_>>().len() as f64,
    count(&MENTION) as f64,
    count(&HASHTAG) as f64,
    tags[0],
    tags[1],
    tags[2],
    tags[3],
    emoji as f64,
    ratio(emoji, length),
    count(&INVISIBLE) as f64,
    ratio(count(&UPPER), count(&LETTER)),
    ratio(count(&NUMBER), length),
    ratio(count(&PUNCTUATION), length),
    0.,
  ]
}

fn group(notes: &[NspamNote]) -> [f64; 6] {
  let mut bodies = HashSet::new();
  let mut firsts = HashMap::new();
  let mut stamps = notes.iter().map(|n| n.created_at).filter(|t| *t != 0);
  let first = stamps.next().unwrap_or_default();
  let (min, max) = stamps.fold((first, first), |(min, max), stamp| {
    (min.min(stamp), max.max(stamp))
  });
  let mut tokens = Vec::new();
  let mut lengths = Vec::new();
  let mut similarity = 0.;
  let mut pairs = 0usize;
  for note in notes {
    let body = default_case_fold_str(&INVISIBLE.replace_all(&note.content, ""))
      .trim_matches(python_space)
      .chars()
      .take(200)
      .collect::<String>();
    if !body.is_empty() {
      bodies.insert(body);
    }
    lengths.push(note.content.chars().count() as f64);
    let content = default_case_fold_str(&note.content);
    let mut group = GROUP_TOKEN
      .find_iter(&content)
      .map(|m| m.as_str().to_owned())
      .peekable();
    if let Some(first) = group.peek() {
      *firsts.entry(first.clone()).or_insert(0usize) += 1;
    }
    let set = group.collect::<HashSet<String>>();
    for previous in &tokens {
      let intersection = set.intersection(previous).count();
      let union = set.len() + previous.len() - intersection;
      if union != 0 {
        similarity += ratio(intersection, union);
        pairs += 1;
      }
    }
    tokens.push(set);
  }
  let count = notes.len() as f64;
  if count < 2. {
    return [count, 0., bodies.len() as f64, 0., 0., 0.];
  }
  let mean = lengths.iter().sum::<f64>() / count;
  let deviation = (lengths.iter().map(|n| (n - mean).powi(2)).sum::<f64>() / count).sqrt();
  [
    count,
    (max - min) as f64 / 3600.,
    bodies.len() as f64,
    deviation,
    firsts.values().max().copied().unwrap_or_default() as f64 / count,
    similarity / pairs.max(1) as f64,
  ]
}

pub fn extract_nspam_features(notes: &[NspamNote]) -> NspamFeatures {
  let mut features = NspamFeatures::new();
  let mut dense = [0.; 17];
  let mut words = String::new();
  for note in notes {
    let text: String = note.content.nfkc().collect();
    char_grams(&mut features, &text);
    let visible = INVISIBLE.replace_all(&text, "");
    let hosts = URL.replace_all(&visible, |caps: &regex::Captures| {
      format!("http://{}", caps[1].to_lowercase())
    });
    let normalized = default_case_fold_str(&hosts);
    words.push_str(
      WHITESPACE
        .replace_all(&normalized, " ")
        .trim_matches(python_space),
    );
    words.push(' ');
    for (field, value) in dense.iter_mut().zip(structure(note)) {
      *field += value;
    }
  }
  word_grams(&mut features, &words);
  let averaged = dense.map(|sum| sum / notes.len().max(1) as f64);
  for (i, value) in averaged.into_iter().chain(group(notes)).enumerate() {
    if value != 0. {
      features.insert(NSPAM_HASH_BUCKETS * 2 + i, value as f32 as f64);
    }
  }
  features
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn changing_utf8_input_lengths_preserves_signed_hashes_and_existing_weights() {
    let cases = [
      ("", 0, 1),
      ("a", 92594, 1),
      ("ab", 10401, -1),
      ("abc", 27654, -1),
      ("abcd", 92010, 1),
      ("abcde", 25866, -1),
      ("é", 67463, 1),
      ("日本語", 101737, -1),
      ("💜", 126606, 1),
      ("a💜b", 117691, -1),
      ("\u{fffd}", 88383, -1),
      ("\u{fffd}x\u{fffd}", 25902, -1),
      (&"\u{800}".repeat(100), 10402, -1),
      ("x", 39707, 1),
      ("", 0, 1),
      (&"😀".repeat(1000), 6089, 1),
      ("z", 91625, -1),
    ];
    let mut features = NspamFeatures::from([(NSPAM_HASH_BUCKETS, 7.)]);
    let mut expected = features.clone();
    for (gram, index, value) in cases {
      hash_gram(&mut features, NSPAM_HASH_BUCKETS, gram);
      *expected.entry(NSPAM_HASH_BUCKETS + index).or_default() += f64::from(value);
      assert_eq!(features, expected);
    }
  }

  #[derive(Deserialize)]
  struct Buckets {
    token: String,
    word_buckets: Vec<Bucket>,
    char_wb_buckets: Vec<Bucket>,
  }
  #[derive(Debug, PartialEq, Deserialize)]
  struct Bucket {
    index: usize,
    value: f64,
  }
  #[test]
  fn word_and_character_ngrams_match_the_nspam_sklearn_vectors() {
    let cases: Vec<Buckets> =
      serde_json::from_str(include_str!("fixtures/hashes-v2.4.json")).unwrap();
    for case in cases {
      let mut features = NspamFeatures::new();
      word_grams(&mut features, &case.token);
      char_grams(&mut features, &case.token);
      let mut words = vec![];
      let mut chars = vec![];
      for (i, v) in features {
        let bucket = Bucket {
          index: i % NSPAM_HASH_BUCKETS,
          value: v,
        };
        if i >= NSPAM_HASH_BUCKETS {
          words.push(bucket);
        } else {
          chars.push(bucket);
        }
      }
      words.sort_by_key(|b| b.index);
      chars.sort_by_key(|b| b.index);
      assert_eq!(words, case.word_buckets);
      assert_eq!(&chars[..case.char_wb_buckets.len()], case.char_wb_buckets);
    }
  }
}
