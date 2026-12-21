use std::{sync::Arc, time::Duration};

use ciborium::Value as Cbor;
use rx_rust::{
  observable::Observable, observer::boxed_observer::SendBoxedObserver,
  operators::creating::create::Create,
};

use crate::rx::{self, Flow, ObservableExt, Observer, Rx, Termination};

use super::{TokenInput, WalletError, WalletResult};

pub const ANIMATED_QR_INTERVAL: [Duration; 3] = [
  Duration::from_millis(500),
  Duration::from_millis(250),
  Duration::from_millis(150),
];
pub const ANIMATED_QR_FRAGMENTS: [usize; 3] = [50, 100, 150];

const MAX_PARTS: usize = 2048;
const BAD_QR: WalletError = WalletError::Invalid("animated QR fragment");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SendAnimatedOptions {
  pub interval: Duration,
  pub fragment_length: usize,
}
impl Default for SendAnimatedOptions {
  fn default() -> Self {
    Self {
      interval: ANIMATED_QR_INTERVAL[2],
      fragment_length: ANIMATED_QR_FRAGMENTS[1],
    }
  }
}

#[derive(Clone, Debug, PartialEq)]
pub enum AnimatedQr {
  Progress(f64),
  Token(String),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AnimatedQrError<E> {
  #[error("animated QR source failed")]
  Source(E),
  #[error("animated QR decoder failed to initialize: {0}")]
  Initialization(WalletError),
  #[error("animated QR input completed before a complete UR was decoded")]
  Incomplete,
  #[error("invalid animated QR fragment")]
  Invalid,
}

fn payload(token: &str) -> WalletResult<Vec<u8>> {
  let mut data = Vec::new();
  ciborium::into_writer(&Cbor::Bytes(token.as_bytes().to_vec()), &mut data)
    .map(|()| data)
    .map_err(|_| BAD_QR)
}

pub fn send_animated(
  token: impl Into<TokenInput>,
  options: SendAnimatedOptions,
) -> Rx<String, WalletError> {
  let token = Arc::new(token.into());
  rx::try_cold(move || {
    let token = token.clone();
    async_stream::try_stream! {
      let token = token.encoded()?;
      let length = options.fragment_length;
      if !(1..=1024).contains(&length) || token.len() > length * MAX_PARTS {
        Err(BAD_QR)?;
      }
      let data = payload(&token)?;
      let mut encoder = ur::Encoder::bytes(&data, length).map_err(|_| BAD_QR)?;
      if encoder.fragment_count() > MAX_PARTS {
        Err(BAD_QR)?;
      }
      loop {
        tokio::time::sleep(options.interval).await;
        yield if encoder.fragment_count() == 1 {
          ur::encode(&data, &ur::Type::Bytes)
        } else {
          encoder.next_part().map_err(|_| BAD_QR)?
        }
      }
    }
  })
}

#[derive(Default)]
struct Decoder {
  inner: ur::Decoder,
  received: usize,
}

impl Decoder {
  fn receive(&mut self, part: &str) -> WalletResult<Option<String>> {
    if part.len() > 4096 || self.received >= MAX_PARTS * 4 {
      return Err(BAD_QR);
    }
    self.received += 1;
    let path = part.strip_prefix("ur:bytes/").ok_or(BAD_QR)?;
    let data = if let Some((header, _)) = path.split_once('/') {
      // Check the fragment count before allowing the fountain decoder to
      // allocate indices for an externally supplied sequence.
      let (_, count) = header.split_once('-').ok_or(BAD_QR)?;
      if count.parse::<usize>().map_err(|_| BAD_QR)? > MAX_PARTS {
        return Err(BAD_QR);
      }
      self.inner.receive(part).map_err(|_| BAD_QR)?;
      let Some(data) = self.inner.message().map_err(|_| BAD_QR)? else {
        return Ok(None);
      };
      data
    } else {
      ur::decode(part).map_err(|_| BAD_QR)?.1
    };
    let value: Cbor = ciborium::from_reader(&data[..]).map_err(|_| BAD_QR)?;
    let bytes = value.as_bytes().ok_or(BAD_QR)?;
    Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
  }

  fn progress(&self) -> f64 {
    let count = self.inner.fragment_count() as f64;
    if count == 0.0 {
      0.0
    } else if self.inner.complete() {
      1.0
    } else {
      (self.received as f64 / (count * 1.75)).min(0.99)
    }
  }
}

struct Scan<E> {
  initialize: Arc<dyn Fn() -> WalletResult<ur::Decoder> + Send + Sync>,
  decoder: Option<Decoder>,
  observer: Option<SendBoxedObserver<'static, AnimatedQr, AnimatedQrError<E>>>,
}

impl<E> Observer<String, E> for Scan<E> {
  fn on_next(&mut self, mut part: String) -> Flow {
    part.make_ascii_lowercase();
    if !part.starts_with("ur:bytes") {
      return Flow::Continue(());
    }
    let mut observer = self
      .observer
      .take()
      .expect("a stopped observer cannot receive another fragment");
    if self.decoder.is_none() {
      match (self.initialize)() {
        Ok(inner) => self.decoder = Some(Decoder { inner, received: 0 }),
        Err(error) => {
          observer.on_termination(Termination::Error(AnimatedQrError::Initialization(error)));
          return Flow::Break(());
        }
      }
    }
    let decoder = self.decoder.as_mut().expect("decoder initialized");
    match decoder.receive(&part) {
      Ok(value) => {
        observer.on_next(AnimatedQr::Progress(decoder.progress()))?;
        if let Some(text) = value {
          observer.on_next(AnimatedQr::Token(text))?;
          observer.on_termination(Termination::Completed);
        } else {
          self.observer = Some(observer);
          return Flow::Continue(());
        }
      }
      Err(_) => observer.on_termination(Termination::Error(AnimatedQrError::Invalid)),
    }
    Flow::Break(())
  }

  fn on_termination(self, outcome: Termination<E>) {
    if let Some(observer) = self.observer {
      observer.on_termination(Termination::Error(match outcome {
        Termination::Completed => AnimatedQrError::Incomplete,
        Termination::Error(error) => AnimatedQrError::Source(error),
      }));
    }
  }
}

pub fn receive_animated<E: Clone + Send + 'static>(
  input: Rx<String, E>,
) -> Rx<AnimatedQr, AnimatedQrError<E>> {
  receive_animated_with(input, || Ok(ur::Decoder::default()))
}

pub fn receive_animated_with<E: Clone + Send + 'static>(
  input: Rx<String, E>,
  initialize: impl Fn() -> WalletResult<ur::Decoder> + Send + Sync + 'static,
) -> Rx<AnimatedQr, AnimatedQrError<E>> {
  // Subscribe synchronously to a hot camera. Rust links UR statically so the
  // first matching frame can initialize the decoder without buffering a queue.
  let initialize = Arc::new(initialize);
  let decoded = Create::shared_boxed(move |observer| {
    input.subscribe(Scan {
      initialize: initialize.clone(),
      decoder: None,
      observer: Some(observer),
    })
  })
  .into_cloneable_boxed();
  rx::share_replay(decoded, 1, true)
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::wallet::{encode_token, tests::token};
  use crate::{rx::Subject, streams::Capacity};
  use futures_util::StreamExt;
  use parking_lot::Mutex;

  #[tokio::test(start_paused = true)]
  async fn animation_encodes_tokens_after_subscription_and_forwards_startup_errors() {
    let input = token(1, "proof");
    let expected = encode_token(&input).unwrap();
    let animated = send_animated(input.clone(), SendAnimatedOptions::default());
    let values = rx::try_bounded(receive_animated(animated), Capacity::new(8).unwrap())
      .collect::<Vec<_>>()
      .await;
    assert_eq!(values.last(), Some(&Ok(AnimatedQr::Token(expected))));
    let mut invalid = input;
    invalid.proofs[0].id = "legacy".into();
    let error = encode_token(&invalid).unwrap_err();
    let source = send_animated(invalid, SendAnimatedOptions::default());
    for _ in 0..2 {
      let mut stream = rx::try_bounded(source.clone(), Capacity::new(1).unwrap());
      assert_eq!(
        stream.next().await,
        Some(Err(rx::DeliveryError::Source(error.clone())))
      );
      assert_eq!(stream.next().await, None);
    }
  }

  #[test]
  fn cancelled_scans_never_initialize_or_receive_errors_and_live_scans_do_both() {
    for (failed, malformed) in [(false, false), (true, false), (false, true)] {
      let mut camera = Subject::<String, &str>::shared();
      let count = Arc::new(Mutex::new(0));
      let initialized = count.clone();
      let disposed = Arc::new(Mutex::new(false));
      let teardown = disposed.clone();
      let input = camera
        .clone()
        .do_before_disposal(move || *teardown.lock() = true)
        .into_cloneable_boxed();
      let source = receive_animated_with(input, move || {
        *initialized.lock() += 1;
        if failed {
          Err(WalletError::Storage)
        } else {
          Ok(ur::Decoder::default())
        }
      });
      assert_eq!(*count.lock(), 0);
      type Outcome = Termination<AnimatedQrError<&'static str>>;
      let subscribe = |values: Arc<Mutex<Vec<AnimatedQr>>>, done: Arc<Mutex<Option<Outcome>>>| {
        source.clone().subscribe_with_callback(
          move |value| values.lock().push(value),
          move |outcome| *done.lock() = Some(outcome),
        )
      };
      let cancelled_values = Arc::new(Mutex::new(Vec::new()));
      let cancelled_result = Arc::new(Mutex::new(None));
      let a = subscribe(cancelled_values.clone(), cancelled_result.clone());
      drop(a);
      assert!(*disposed.lock());
      let part = if malformed {
        "ur:bytes/test".to_owned()
      } else {
        ur::encode(&payload("small").unwrap(), &ur::Type::Bytes)
      };
      let _ = camera.on_next(part.clone());
      assert_eq!(*count.lock(), 0);
      let values = Arc::new(Mutex::new(Vec::new()));
      let result = Arc::new(Mutex::new(None));
      let _b = subscribe(values.clone(), result.clone());
      let _ = camera.on_next("junk".to_owned());
      assert_eq!(*count.lock(), 0);
      let _ = camera.on_next(part);
      assert_eq!(*count.lock(), 1);
      assert!(cancelled_values.lock().is_empty());
      assert!(cancelled_result.lock().is_none());
      if failed {
        assert_eq!(
          *result.lock(),
          Some(Termination::Error(AnimatedQrError::Initialization(
            WalletError::Storage
          )))
        );
        assert!(values.lock().is_empty());
      } else if malformed {
        assert_eq!(
          *result.lock(),
          Some(Termination::Error(AnimatedQrError::Invalid))
        );
        assert!(values.lock().is_empty());
      } else {
        assert_eq!(*result.lock(), Some(Termination::Completed));
        assert_eq!(
          values.lock().last(),
          Some(&AnimatedQr::Token("small".into()))
        );
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn loops_until_disposal_then_recovers_ten_parts_and_replays_the_completed_result() {
    let text = "t".repeat(930);
    let options = SendAnimatedOptions::default();
    assert_eq!(options.interval, Duration::from_millis(150));
    assert_eq!(options.fragment_length, 100);
    let source = send_animated(&text, options);
    let mut raw = rx::try_bounded(source.clone(), Capacity::new(1).unwrap());
    for i in 1..=11 {
      assert!(
        raw
          .next()
          .await
          .unwrap()
          .unwrap()
          .starts_with(&format!("ur:bytes/{i}-10/"))
      );
    }
    drop(raw);
    let decoded = receive_animated(source);
    let values = rx::try_bounded(decoded.clone(), Capacity::new(16).unwrap())
      .collect::<Vec<_>>()
      .await;
    assert_eq!(values.len(), 11);
    assert_eq!(values[0], Ok(AnimatedQr::Progress(1.0 / 17.5)));
    assert_eq!(values[9], Ok(AnimatedQr::Progress(1.0)));
    assert_eq!(values[10], Ok(AnimatedQr::Token(text.clone())));
    let replay = rx::try_bounded(decoded, Capacity::new(1).unwrap())
      .collect::<Vec<_>>()
      .await;
    assert_eq!(replay, vec![Ok(AnimatedQr::Token(text))]);
    let small = receive_animated(send_animated("short", options));
    let values = rx::try_bounded(small, Capacity::new(2).unwrap())
      .collect::<Vec<_>>()
      .await;
    assert_eq!(
      values,
      vec![
        Ok(AnimatedQr::Progress(0.0)),
        Ok(AnimatedQr::Token("short".into()))
      ]
    );
    for (length, size) in [(0, 1), (1, MAX_PARTS + 1), (1, MAX_PARTS)] {
      let source = send_animated(
        "a".repeat(size),
        SendAnimatedOptions {
          fragment_length: length,
          ..options
        },
      );
      assert!(
        rx::try_bounded(source, Capacity::new(1).unwrap())
          .next()
          .await
          .unwrap()
          .is_err()
      );
    }
  }

  #[test]
  fn hot_scan_subscribes_immediately_normalizes_case_and_resets_after_last_observer() {
    let mut camera = Subject::<String, &str>::shared();
    let data = payload("wallet").unwrap();
    let mut parts = ur::Encoder::bytes(&data, 4).unwrap();
    let first = parts.next_part().unwrap();
    let last = parts.next_part().unwrap().to_uppercase();
    let decoded = receive_animated(camera.clone().into_cloneable_boxed());
    let values = Arc::new(Mutex::new(Vec::new()));
    let subscribe = || {
      let seen = values.clone();
      decoded.clone().subscribe_with_callback(
        move |value| seen.lock().push(value),
        |outcome| assert_eq!(outcome, Termination::Completed),
      )
    };
    let a = subscribe();
    let _ = camera.on_next("junk".into());
    let _ = camera.on_next(first.clone());
    assert_eq!(values.lock().len(), 1);
    let b = subscribe();
    assert_eq!(values.lock().len(), 2);
    drop((a, b));
    let _c = subscribe();
    let _ = camera.on_next(last);
    assert_eq!(values.lock().len(), 3);
    let _ = camera.on_next(first);
    assert_eq!(
      values.lock().last(),
      Some(&AnimatedQr::Token("wallet".into()))
    );
  }

  #[test]
  fn dropping_during_progress_or_after_value_stops_the_decoder() {
    use rx_rust::observer::callback_observer::CallbackObserver;
    let single = ur::encode(&payload("small").unwrap(), &ur::Type::Bytes);
    for after_progress in [true, false] {
      let observer = CallbackObserver::new(
        move |value| {
          if after_progress || matches!(value, AnimatedQr::Token(_)) {
            Flow::Break(())
          } else {
            Flow::Continue(())
          }
        },
        drop,
      );
      let mut scan = Scan::<&str> {
        initialize: Arc::new(|| Ok(ur::Decoder::default())),
        decoder: None,
        observer: Some(SendBoxedObserver::new(observer)),
      };
      assert!(scan.on_next(single.clone()).is_break());
      scan.on_termination(Termination::Completed);
    }
    let mut decoder = Decoder::default();
    assert!(decoder.receive("ur:bytes/invalid/part").is_err());
    assert!(
      decoder
        .receive(&ur::encode(&[0x01], &ur::Type::Bytes))
        .is_err()
    );
  }

  #[test]
  fn multipart_checksum_is_verified_even_when_individual_parts_decode() {
    let mut decoder = Decoder::default();
    let fragment = |index: u8, data: &[u8]| {
      let part = Cbor::Array(vec![
        index.into(),
        2u8.into(),
        4u8.into(),
        1u8.into(),
        Cbor::Bytes(data.to_vec()),
      ]);
      let mut bytes = vec![];
      ciborium::into_writer(&part, &mut bytes).unwrap();
      ur::encode(&bytes, &ur::Type::Bytes).replacen("ur:bytes/", &format!("ur:bytes/{index}-2/"), 1)
    };
    assert_eq!(decoder.receive(&fragment(1, &[0x43, b'a'])), Ok(None));
    assert_eq!(decoder.receive(&fragment(2, b"bc")), Err(BAD_QR));
    assert!(decoder.inner.complete());
  }

  #[test]
  fn incomplete_malformed_overlarge_and_source_failures_are_distinct() {
    for (part, source_error, expected) in [
      ("junk", None, AnimatedQrError::Incomplete),
      ("junk", Some("camera"), AnimatedQrError::Source("camera")),
      ("ur:bytes", None, AnimatedQrError::Invalid),
      ("ur:bytes/bad", None, AnimatedQrError::Invalid),
      ("ur:bytes/1-99999/bad", None, AnimatedQrError::Invalid),
      ("ur:bytes/1-x/bad", None, AnimatedQrError::Invalid),
      ("ur:bytes/1-2/bad", None, AnimatedQrError::Invalid),
    ] {
      let mut input = Subject::<String, &str>::shared();
      let decoded = receive_animated(input.clone().into_cloneable_boxed());
      let result = Arc::new(Mutex::new(None));
      let done = result.clone();
      let _sub = decoded.subscribe_with_callback(drop, move |outcome| *done.lock() = Some(outcome));
      let _ = input.on_next(part.into());
      input.on_termination(source_error.map_or(Termination::Completed, Termination::Error));
      assert_eq!(*result.lock(), Some(Termination::Error(expected)));
    }
    let mut decoder = Decoder::default();
    assert!(
      decoder
        .receive(&format!("ur:bytes/{}", "a".repeat(4096)))
        .is_err()
    );
    assert!(
      decoder
        .receive(&ur::encode(&[0xff], &ur::Type::Bytes))
        .is_err()
    );
  }
}
