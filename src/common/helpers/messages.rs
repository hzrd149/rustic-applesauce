use super::{first, is_valid_file_message, named, value};
use crate::{
  Event,
  event::{SignableEvent, StoreEvent},
  helpers::{
    CachedEvent, ContentError, Rumor, get_encrypted_content, is_encrypted_content_unlocked,
    lock_encrypted_content, unlock_encrypted_content,
  },
  signers::Signer,
};
use indexmap::IndexSet;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MessageError {
  #[error("Can only get participants from direct message event (4, 14, 15)")]
  InvalidKind,
  #[error("No correspondent found")]
  MissingCorrespondent,
  #[error(transparent)]
  Content(#[from] ContentError),
}

pub fn group_message_events<M: SignableEvent + Clone>(
  events: &[M],
  buffer: Option<u64>,
) -> Vec<Vec<M>> {
  let buffer = buffer.unwrap_or(300);
  let mut groups: Vec<Vec<M>> = Vec::new();
  for message in events {
    let payload = message.signing_payload();
    if let Some(group) = groups.last_mut()
      && group[0].signing_payload().pubkey == payload.pubkey
      && group[0]
        .signing_payload()
        .created_at
        .abs_diff(payload.created_at)
        < buffer
    {
      group.push(message.clone());
    } else {
      groups.push(vec![message.clone()]);
    }
  }
  groups
}

pub trait ConversationParticipants {
  fn participants(&self) -> Result<IndexSet<String>, MessageError>;
}
fn message_participants(message: &impl StoreEvent) -> Result<IndexSet<String>, MessageError> {
  let payload = message.signing_payload();
  if !matches!(payload.kind, 4 | 14 | 15) {
    return Err(MessageError::InvalidKind);
  }
  Ok(
    std::iter::once(payload.pubkey.clone())
      .chain(named(payload.tags, "p").filter_map(|t| t.get(1).cloned()))
      .collect(),
  )
}
impl ConversationParticipants for Event {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    message_participants(self)
  }
}
impl ConversationParticipants for Rumor {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    message_participants(self)
  }
}
impl ConversationParticipants for CachedEvent {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    (**self).participants()
  }
}
impl ConversationParticipants for str {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    Ok(self.split(':').map(str::to_owned).collect())
  }
}
impl ConversationParticipants for String {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    self.as_str().participants()
  }
}
impl ConversationParticipants for [String] {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    Ok(self.iter().cloned().collect())
  }
}
impl ConversationParticipants for Vec<String> {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    self.as_slice().participants()
  }
}
impl<const N: usize> ConversationParticipants for [String; N] {
  fn participants(&self) -> Result<IndexSet<String>, MessageError> {
    self.as_slice().participants()
  }
}
pub fn get_conversation_participants<T: ConversationParticipants + ?Sized>(
  source: &T,
) -> Result<Vec<String>, MessageError> {
  Ok(source.participants()?.into_iter().collect())
}
pub fn create_conversation_identifier(participants: &[String]) -> String {
  let mut list = participants.iter().map(String::as_str).collect::<Vec<_>>();
  list.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
  list.dedup();
  list.join(":")
}
pub fn get_conversation_identifier_from_message(
  message: &impl ConversationParticipants,
) -> Result<String, MessageError> {
  Ok(create_conversation_identifier(
    &get_conversation_participants(message)?,
  ))
}

pub fn is_legacy_message_unlocked(event: &CachedEvent) -> bool {
  is_encrypted_content_unlocked(event)
}
pub struct UnlockedLegacyMessage<'a> {
  pub message: &'a CachedEvent,
  pub plaintext: &'a str,
}
impl<'a> TryFrom<&'a CachedEvent> for UnlockedLegacyMessage<'a> {
  type Error = MessageError;
  fn try_from(message: &'a CachedEvent) -> Result<Self, Self::Error> {
    if message.kind != 4 {
      return Err(MessageError::InvalidKind);
    }
    let plaintext = get_encrypted_content(message).ok_or(ContentError::Malformed)?;
    Ok(Self { message, plaintext })
  }
}
pub fn get_legacy_message_correspondent<'a>(message: &'a Event, user: &str) -> Option<&'a str> {
  if message.pubkey == user {
    value(message, "p")
  } else {
    Some(&message.pubkey)
  }
}
pub use get_legacy_message_correspondent as get_legacy_message_receiver;
pub use get_legacy_message_correspondent as get_legacy_message_corraspondant;
pub fn get_legacy_message_sender(message: &Event) -> &str {
  &message.pubkey
}
pub fn get_legacy_message_parent(message: &Event) -> Option<&str> {
  value(message, "e")
}
pub fn is_valid_legacy_message(event: &Event) -> bool {
  event.kind == 4
    && get_legacy_message_correspondent(event, &event.pubkey).is_some()
    && !event.content.is_empty()
}
pub async fn unlock_legacy_message<'a>(
  message: &'a mut CachedEvent,
  user: &str,
  signer: &dyn Signer,
) -> Result<&'a str, MessageError> {
  if get_encrypted_content(message).is_some_and(|s| !s.is_empty()) {
    return Ok(get_encrypted_content(message).expect("checked plaintext"));
  }
  let peer = get_legacy_message_correspondent(message, user)
    .filter(|s| !s.is_empty())
    .ok_or(MessageError::MissingCorrespondent)?
    .to_owned();
  Ok(unlock_encrypted_content(message, &peer, signer).await?)
}
pub fn lock_legacy_message(message: &mut CachedEvent) {
  lock_encrypted_content(message)
}

pub fn is_wrapped_message(rumor: &impl StoreEvent) -> bool {
  rumor.signing_payload().kind == 14 || is_valid_file_message(rumor)
}
pub fn get_wrapped_message_subject(message: &impl StoreEvent) -> Option<&str> {
  first(message.signing_payload().tags, "subject")?
    .get(1)
    .map(String::as_str)
}
pub fn get_wrapped_message_parent(message: &impl StoreEvent) -> Option<&str> {
  first(message.signing_payload().tags, "e")?
    .get(1)
    .map(String::as_str)
}
pub fn get_wrapped_message_sender(message: &impl StoreEvent) -> &str {
  message.signing_payload().pubkey
}
pub use get_wrapped_message_sender as get_wrapped_messsage_sender;
pub fn get_wrapped_message_receiver(message: &impl StoreEvent) -> Option<&str> {
  let payload = message.signing_payload();
  named(payload.tags, "p")
    .filter_map(|t| t.get(1))
    .find(|id| *id != payload.pubkey)
    .map(String::as_str)
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::signers::PrivateKeySigner;

  #[test]
  fn conversation_identifiers_collapse_duplicates_but_preserve_participant_order() {
    let mut message = event(
      14,
      &[
        &["p", "alice"],
        &["p", "bob"],
        &["p", "alice"],
        &["p", "charlie"],
        &["subject", "team"],
        &["e", "parent"],
      ],
    );
    message.pubkey = "bob".into();
    assert!(is_wrapped_message(&message));
    assert_eq!(get_wrapped_message_parent(&message), Some("parent"));
    assert_eq!(get_wrapped_message_subject(&message), Some("team"));
    assert_eq!(get_wrapped_message_receiver(&message), Some("alice"));
    assert_eq!(get_wrapped_message_sender(&message), "bob");
    assert_eq!(get_wrapped_messsage_sender(&message), "bob");
    let participants = get_conversation_participants(&message).unwrap();
    assert_eq!(participants, ["bob", "alice", "charlie"]);
    let rumor: Rumor = serde_json::from_value(serde_json::to_value(&message).unwrap()).unwrap();
    assert_eq!(get_conversation_participants(&rumor).unwrap(), participants);
    assert_eq!(
      get_conversation_identifier_from_message(&rumor).unwrap(),
      "alice:bob:charlie"
    );
    assert_eq!(get_wrapped_message_subject(&rumor), Some("team"));
    assert_eq!(get_wrapped_message_parent(&rumor), Some("parent"));
    assert_eq!(get_wrapped_message_sender(&rumor), "bob");
    assert_eq!(get_wrapped_message_receiver(&rumor), Some("alice"));
    assert_eq!(
      group_message_events(&[rumor.clone(), rumor], None)[0].len(),
      2
    );
    assert_eq!(
      get_conversation_participants(&["alice".to_owned(), "bob".into(), "alice".into()]).unwrap(),
      ["alice", "bob"]
    );
    assert_eq!(get_wrapped_message_subject(&event(14, &[])), None);
    assert_eq!(get_wrapped_message_parent(&event(14, &[])), None);
    assert_eq!(
      get_conversation_participants(&CachedEvent::new(message.clone())).unwrap(),
      participants
    );
    assert_eq!(
      get_conversation_participants("bob:alice:bob:charlie").unwrap(),
      participants
    );
    assert_eq!(
      get_conversation_participants(&"bob:alice:charlie".to_owned()).unwrap(),
      participants
    );
    assert_eq!(
      get_conversation_participants(&participants).unwrap(),
      participants
    );
    assert_eq!(
      get_conversation_participants(&participants[..]).unwrap(),
      participants
    );
    assert_eq!(
      create_conversation_identifier(&["z".into(), "a".into(), "z".into()]),
      "a:z"
    );
    assert_eq!(
      get_conversation_identifier_from_message(&message).unwrap(),
      "alice:bob:charlie"
    );
    message.kind = 15;
    assert!(!is_wrapped_message(&message));
    message.content = "https://files.test/doc".into();
    message
      .tags
      .push(vec!["file-type".into(), "text/plain".into()]);
    assert!(is_wrapped_message(&message));
    assert_eq!(
      get_conversation_participants(&message).unwrap(),
      participants
    );
    message.kind = 1;
    assert_eq!(
      get_conversation_identifier_from_message(&message),
      Err(MessageError::InvalidKind)
    );
  }

  #[test]
  fn grouping_uses_distance_from_first_message_and_strict_window() {
    let mut messages = vec![event(4, &[]); 5];
    for (index, e) in messages.iter_mut().enumerate() {
      e.created_at = 1000 - 150 * index as u64;
    }
    messages[3].pubkey = "another".into();
    assert_eq!(
      group_message_events(&messages, None)
        .iter()
        .map(Vec::len)
        .collect::<Vec<_>>(),
      [2, 1, 1, 1]
    );
    assert_eq!(group_message_events(&messages, Some(0)).len(), 5);
  }

  #[tokio::test]
  async fn legacy_correspondents_work_for_sender_receiver_and_cached_unlocks() {
    let alice = PrivateKeySigner::new();
    let bob = PrivateKeySigner::new();
    let mut message = event(4, &[&["p", &bob.public_key()], &["e", "parent"]]);
    message.pubkey = alice.public_key();
    assert!(!is_valid_legacy_message(&message));
    message.content = alice
      .nip04_encrypt(&bob.public_key(), "old mail")
      .await
      .unwrap();
    assert!(is_valid_legacy_message(&message));
    assert_eq!(get_legacy_message_parent(&message), Some("parent"));
    assert_eq!(get_legacy_message_sender(&message), alice.public_key());
    assert_eq!(
      get_legacy_message_correspondent(&message, &alice.public_key()),
      Some(bob.public_key().as_str())
    );
    assert_eq!(
      get_legacy_message_corraspondant(&message, &bob.public_key()),
      Some(alice.public_key().as_str())
    );
    assert_eq!(
      get_legacy_message_receiver(&message, &bob.public_key()),
      Some(alice.public_key().as_str())
    );
    assert_eq!(
      get_conversation_participants(&message).unwrap(),
      [alice.public_key(), bob.public_key()]
    );
    let mut cached = CachedEvent::new(message.clone());
    assert_eq!(
      unlock_legacy_message(&mut cached, &bob.public_key(), &bob)
        .await
        .unwrap(),
      "old mail"
    );
    assert!(is_legacy_message_unlocked(&cached));
    let unlocked = UnlockedLegacyMessage::try_from(&cached).unwrap();
    assert_eq!(unlocked.message.id, message.id);
    assert_eq!(unlocked.plaintext, "old mail");
    assert!(UnlockedLegacyMessage::try_from(&CachedEvent::new(event(14, &[]))).is_err());
    assert_eq!(
      unlock_legacy_message(&mut cached, "irrelevant", &alice)
        .await
        .unwrap(),
      "old mail"
    );
    lock_legacy_message(&mut cached);
    assert!(!is_legacy_message_unlocked(&cached));
    assert!(UnlockedLegacyMessage::try_from(&cached).is_err());
    let mut invalid = CachedEvent::new(Event {
      content: "invalid".into(),
      ..message.clone()
    });
    assert!(
      unlock_legacy_message(&mut invalid, &bob.public_key(), &bob)
        .await
        .is_err()
    );
    assert!(!is_legacy_message_unlocked(&invalid));
    assert_eq!(
      unlock_legacy_message(&mut cached, &alice.public_key(), &alice)
        .await
        .unwrap(),
      "old mail"
    );
    message.tags.clear();
    assert!(!is_valid_legacy_message(&message));
    assert_eq!(
      unlock_legacy_message(&mut message.into(), &alice.public_key(), &alice).await,
      Err(MessageError::MissingCorrespondent)
    );
  }
}
