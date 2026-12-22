//! One-use NIP-98 challenges for the loopback remote-signer login endpoint.

use std::{
  collections::VecDeque,
  time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use parking_lot::Mutex;
use rand::{RngCore, rngs::OsRng};
use rustic_applesauce::{Event, signers::verify_event};

const CHALLENGE_TTL_SECS: u64 = 60;
const MAX_OUTSTANDING_CHALLENGES: usize = 128;
const NIP98_KIND: u64 = 27_235;

#[derive(Default)]
pub struct Challenges {
  outstanding: Mutex<VecDeque<Challenge>>,
}

struct Challenge {
  nonce: String,
  issued_at: u64,
}

impl Challenges {
  /// Issues a cryptographically random challenge for one NIP-98 proof.
  pub fn issue(&self) -> String {
    let mut bytes = [0_u8; 32];
    OsRng.fill_bytes(&mut bytes);
    let nonce = hex::encode(bytes);
    let now = unix_time();
    let mut outstanding = self.outstanding.lock();
    prune_expired(&mut outstanding, now);
    while outstanding.len() >= MAX_OUTSTANDING_CHALLENGES {
      outstanding.pop_front();
    }
    outstanding.push_back(Challenge {
      nonce: nonce.clone(),
      issued_at: now,
    });
    nonce
  }

  /// Verifies a fresh, one-use NIP-98 authorization and returns its signer.
  pub fn verify(&self, authorization: &str, url: &str) -> Option<String> {
    let now = unix_time();
    let event = parse_authorization(authorization)?;
    let nonce = valid_proof(&event, url, now)?;

    if !verify_event(&event) {
      return None;
    }

    let mut outstanding = self.outstanding.lock();
    prune_expired(&mut outstanding, now);
    let index = outstanding
      .iter()
      .position(|challenge| challenge.nonce == nonce)?;
    outstanding.remove(index);
    Some(event.pubkey)
  }

  /// Invalidates every outstanding proof, including after sign-out or switching accounts.
  pub fn clear(&self) {
    self.outstanding.lock().clear();
  }
}

fn parse_authorization(authorization: &str) -> Option<Event> {
  let encoded = authorization.strip_prefix("Nostr ")?;
  if encoded.is_empty() || encoded.contains(char::is_whitespace) {
    return None;
  }
  serde_json::from_slice(&STANDARD.decode(encoded).ok()?).ok()
}

fn valid_proof<'a>(event: &'a Event, url: &str, now: u64) -> Option<&'a str> {
  if event.kind != NIP98_KIND
    || !event.content.is_empty()
    || now.abs_diff(event.created_at) > CHALLENGE_TTL_SECS
  {
    return None;
  }

  let (mut audience, mut method, mut challenge) = (false, false, None);
  for tag in &event.tags {
    match tag.as_slice() {
      [name, value] if name == "u" && value == url && !audience => audience = true,
      [name, value] if name == "method" && value == "POST" && !method => method = true,
      [name, value] if name == "challenge" && challenge.is_none() => {
        challenge = Some(value.as_str());
      }
      _ => return None,
    }
  }

  let nonce = challenge?;
  (audience && method && is_lower_hex(nonce, 64)).then_some(nonce)
}

fn prune_expired(outstanding: &mut VecDeque<Challenge>, now: u64) {
  outstanding.retain(|challenge| {
    now
      .checked_sub(challenge.issued_at)
      .is_some_and(|age| age <= CHALLENGE_TTL_SECS)
  });
}

fn unix_time() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_secs()
}

fn is_lower_hex(value: &str, length: usize) -> bool {
  value.len() == length
    && value
      .bytes()
      .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
  use super::*;
  use rustic_applesauce::{
    EventTemplate,
    signers::{PrivateKeySigner, Signer},
  };

  const URL: &str = "http://127.0.0.1:3100/api/login";

  fn header(event: &Event) -> String {
    format!(
      "Nostr {}",
      STANDARD.encode(serde_json::to_vec(event).expect("event is JSON"))
    )
  }

  fn template(nonce: &str) -> EventTemplate {
    EventTemplate {
      kind: NIP98_KIND,
      created_at: unix_time(),
      tags: vec![
        vec!["u".into(), URL.into()],
        vec!["method".into(), "POST".into()],
        vec!["challenge".into(), nonce.into()],
      ],
      content: String::new(),
    }
  }

  async fn signed(signer: &PrivateKeySigner, nonce: &str) -> Event {
    signer.sign_event(template(nonce)).await.unwrap()
  }

  #[tokio::test]
  async fn fresh_signed_proofs_are_accepted_once_and_return_the_signer() {
    let challenges = Challenges::default();
    let nonce = challenges.issue();
    assert!(is_lower_hex(&nonce, 64));
    let signer = PrivateKeySigner::new();
    let proof = signed(&signer, &nonce).await;

    assert_eq!(
      challenges.verify(&header(&proof), URL),
      Some(signer.public_key())
    );
    assert_eq!(challenges.verify(&header(&proof), URL), None);
  }

  #[tokio::test]
  async fn every_required_claim_is_checked_without_consuming_a_rejected_challenge() {
    let signer = PrivateKeySigner::new();
    let challenges = Challenges::default();
    let nonce = challenges.issue();
    let mutations: [fn(&mut EventTemplate); 8] = [
      |event| event.kind = 1,
      |event| event.tags[0][1].push_str("/other"),
      |event| event.tags[1][1] = "GET".into(),
      |event| event.tags.truncate(2),
      |event| event.tags.push(event.tags[2].clone()),
      |event| event.content = "body".into(),
      |event| event.created_at -= CHALLENGE_TTL_SECS + 1,
      |event| event.created_at += CHALLENGE_TTL_SECS + 10,
    ];
    for change in mutations {
      let mut altered = template(&nonce);
      change(&mut altered);
      let rejected = signer.sign_event(altered).await.unwrap();
      assert_eq!(challenges.verify(&header(&rejected), URL), None);
    }
    let accepted = signed(&signer, &nonce).await;
    assert_eq!(
      challenges.verify(&header(&accepted), URL),
      Some(signer.public_key())
    );
  }

  #[tokio::test]
  async fn malformed_unknown_and_tampered_proofs_leave_valid_challenges_available() {
    let challenges = Challenges::default();
    let signer = PrivateKeySigner::new();
    let nonce = challenges.issue();
    let proof = signed(&signer, &nonce).await;

    for authorization in [
      "Bearer not-a-nostr-proof".into(),
      "Nostr not-base64".into(),
      header(&signed(&signer, &"0".repeat(64)).await),
      {
        let mut forged = proof.clone();
        forged.id = "0".repeat(64);
        header(&forged)
      },
    ] {
      assert_eq!(challenges.verify(&authorization, URL), None);
    }

    assert_eq!(
      challenges.verify(&header(&proof), URL),
      Some(signer.public_key())
    );
  }

  #[test]
  fn parsing_and_expiry_helpers_fail_closed() {
    assert_eq!(parse_authorization("Nostr "), None);
    assert_eq!(parse_authorization("Nostr a b"), None);

    let mut outstanding = VecDeque::from([
      Challenge {
        nonce: "a".repeat(64),
        issued_at: 39,
      },
      Challenge {
        nonce: "b".repeat(64),
        issued_at: 41,
      },
      Challenge {
        nonce: "c".repeat(64),
        issued_at: 102,
      },
    ]);
    prune_expired(&mut outstanding, 100);
    assert_eq!(outstanding.len(), 1);
    assert_eq!(outstanding.front().unwrap().nonce, "b".repeat(64));
  }

  #[tokio::test]
  async fn independent_challenges_are_valid_once_each_and_clear_invalidates_all() {
    let challenges = Challenges::default();
    let signer = PrivateKeySigner::new();
    let first = challenges.issue();
    let second = challenges.issue();
    assert_ne!(first, second);
    let first_proof = signed(&signer, &first).await;
    let second_proof = signed(&signer, &second).await;

    assert_eq!(
      challenges.verify(&header(&first_proof), URL),
      Some(signer.public_key())
    );
    assert_eq!(
      challenges.verify(&header(&second_proof), URL),
      Some(signer.public_key())
    );

    let cleared = challenges.issue();
    challenges.clear();
    assert_eq!(
      challenges.verify(&header(&signed(&signer, &cleared).await), URL),
      None
    );
  }

  #[tokio::test]
  async fn expired_and_evicted_challenges_are_never_accepted() {
    let challenges = Challenges::default();
    let signer = PrivateKeySigner::new();
    let expired = challenges.issue();
    challenges.outstanding.lock().front_mut().unwrap().issued_at = 0;
    assert_eq!(
      challenges.verify(&header(&signed(&signer, &expired).await), URL),
      None
    );

    let first = challenges.issue();
    let mut last = first.clone();
    for _ in 0..MAX_OUTSTANDING_CHALLENGES {
      last = challenges.issue();
    }
    assert_eq!(
      challenges.outstanding.lock().len(),
      MAX_OUTSTANDING_CHALLENGES
    );
    assert_eq!(
      challenges.verify(&header(&signed(&signer, &first).await), URL),
      None
    );
    assert_eq!(
      challenges.verify(&header(&signed(&signer, &last).await), URL),
      Some(signer.public_key())
    );
  }
}
