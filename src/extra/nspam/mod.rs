mod features;
mod model;

pub use features::*;
pub use model::*;

use crate::Event;
use crate::rx::{ObservableExt, Rx};
use lru::LruCache;
use parking_lot::Mutex;
use std::cmp::Reverse;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub const NSPAM_MAX_BUNDLE: usize = 10;

pub fn is_nspam_reply(event: &Event) -> bool {
  event.kind == 1
    && event
      .tags
      .iter()
      .any(|tag| tag.first().is_some_and(|t| t == "e"))
}

#[derive(Clone, Debug)]
pub struct NspamClassifierOptions {
  pub threshold: f64,
  pub max_authors: NonZeroUsize,
}

impl Default for NspamClassifierOptions {
  fn default() -> Self {
    Self {
      threshold: 0.5,
      max_authors: NonZeroUsize::new(10_000).expect("positive capacity"),
    }
  }
}

#[derive(Default)]
struct Bundle {
  notes: Vec<(String, NspamNote)>,
  score: Option<NspamScore>,
}

#[derive(Clone)]
pub struct NspamClassifier {
  pub threshold: f64,
  model: Arc<NspamModel>,
  bundles: Arc<Mutex<LruCache<String, Bundle>>>,
}

impl NspamClassifier {
  pub fn new(model: NspamModel) -> Self {
    Self::with_options(model, NspamClassifierOptions::default())
  }

  pub fn with_options(model: NspamModel, options: NspamClassifierOptions) -> Self {
    Self {
      threshold: options.threshold,
      model: Arc::new(model),
      bundles: Arc::new(Mutex::new(LruCache::new(options.max_authors))),
    }
  }

  pub async fn load(
    url: Option<&str>,
    options: NspamClassifierOptions,
  ) -> Result<Self, NspamError> {
    Ok(Self::with_options(load_nspam_model(url).await?, options))
  }

  pub fn model(&self) -> &NspamModel {
    &self.model
  }

  pub fn score(&self, events: &[Event]) -> Result<NspamScore, NspamError> {
    let mut replies: Vec<_> = events.iter().filter(|e| is_nspam_reply(e)).collect();
    let first = replies.first().ok_or(NspamError::NoReplies)?;
    if replies.iter().any(|e| e.pubkey != first.pubkey) {
      return Err(NspamError::MixedAuthors);
    }
    replies.sort_by_key(|e| Reverse(e.created_at));
    let notes: Vec<_> = replies
      .into_iter()
      .take(NSPAM_MAX_BUNDLE)
      .map(NspamNote::from)
      .collect();
    Ok(predict_nspam(&self.model, &extract_nspam_features(&notes)))
  }

  pub fn add(&self, event: &Event) -> bool {
    if !is_nspam_reply(event) {
      return false;
    }
    let mut bundles = self.bundles.lock();
    let bundle = bundles.get_or_insert_mut(event.pubkey.clone(), Bundle::default);
    if bundle.notes.iter().any(|(id, _)| id == &event.id) {
      return false;
    }
    let index = bundle
      .notes
      .partition_point(|(_, note)| note.created_at >= event.created_at);
    if index == NSPAM_MAX_BUNDLE {
      return false;
    }
    bundle
      .notes
      .insert(index, (event.id.clone(), NspamNote::from(event)));
    bundle.notes.truncate(NSPAM_MAX_BUNDLE);
    bundle.score = None;
    true
  }

  pub fn get_score(&self, pubkey: &str) -> Option<NspamScore> {
    let mut bundles = self.bundles.lock();
    let bundle = bundles.get_mut(pubkey)?;
    Some(*bundle.score.get_or_insert_with(|| {
      let notes: Vec<_> = bundle.notes.iter().map(|(_, note)| note.clone()).collect();
      predict_nspam(&self.model, &extract_nspam_features(&notes))
    }))
  }

  pub fn is_spam(&self, event: &Event) -> bool {
    if !is_nspam_reply(event) {
      return false;
    }
    self.add(event);
    self
      .get_score(&event.pubkey)
      .is_some_and(|score| score.score >= self.threshold)
  }
}

pub fn filter_spam<E: Send + 'static>(
  source: Rx<Vec<Event>, E>,
  classifier: NspamClassifier,
) -> Rx<Vec<Event>, E> {
  source
    .map(move |mut events| {
      for event in &events {
        classifier.add(event);
      }
      events.retain(|event| !classifier.is_spam(event));
      events
    })
    .into_cloneable_boxed()
}

#[cfg(test)]
mod tests;
