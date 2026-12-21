use super::*;
use crate::extra::messages::{
  incoming,
  tests::{signed, signer},
};
use crate::helpers::ContentError;
use crate::signers::SignerError;
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;

async fn message(sender: u8, peer: u8, text: &str) -> Event {
  let key = signer(peer).public_key();
  let ciphertext = signer(sender).nip04_encrypt(&key, text).await.unwrap();
  signed(sender, 4, 110, &ciphertext, vec![vec!["p".into(), key]]).await
}

struct Prompt {
  calls: AtomicUsize,
  gate: Semaphore,
  reject: Mutex<Vec<String>>,
}
impl Prompt {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      calls: AtomicUsize::new(0),
      gate: Semaphore::new(0),
      reject: Mutex::default(),
    })
  }
  fn calls(&self) -> usize {
    self.calls.load(Ordering::Acquire)
  }
  async fn until(&self, n: usize) {
    while self.calls() < n {
      tokio::task::yield_now().await;
    }
  }
}

#[async_trait]
impl Signer for Prompt {
  async fn get_public_key(&self) -> Result<String, SignerError> {
    signer(1).get_public_key().await
  }
  fn supports_nip04(&self) -> bool {
    true
  }
  async fn nip04_decrypt(&self, peer: &str, ciphertext: &str) -> Result<String, SignerError> {
    self.calls.fetch_add(1, Ordering::Release);
    self.gate.acquire().await.unwrap().forget();
    if self.reject.lock().iter().any(|entry| entry == ciphertext) {
      return Err(SignerError::Rejected);
    }
    signer(1).nip04_decrypt(peer, ciphertext).await
  }
}

struct Cache {
  reads: AtomicUsize,
  writes: AtomicUsize,
  gate: Semaphore,
  items: Mutex<HashMap<String, String>>,
  fail: bool,
}

impl Cache {
  fn new(open: usize, fail: bool) -> Arc<Self> {
    Arc::new(Self {
      reads: AtomicUsize::new(0),
      writes: AtomicUsize::new(0),
      gate: Semaphore::new(open),
      items: Mutex::default(),
      fail,
    })
  }
}

#[async_trait]
impl EncryptedContentCache for Cache {
  async fn get_item(&self, key: &str) -> Result<Option<String>, ContentError> {
    self.reads.fetch_add(1, Ordering::Release);
    self.gate.acquire().await.unwrap().forget();
    if self.fail {
      return Err(ContentError::Storage("read".into()));
    }
    Ok(self.items.lock().get(key).cloned())
  }
  async fn set_item(&self, key: &str, value: &str) -> Result<(), ContentError> {
    self.writes.fetch_add(1, Ordering::Relaxed);
    if self.fail {
      return Err(ContentError::Storage("write".into()));
    }
    self.items.lock().insert(key.into(), value.into());
    Ok(())
  }
}

fn options() -> LegacyMessageDecryptorOptions {
  LegacyMessageDecryptorOptions {
    pubkey: signer(1).public_key(),
    ..Default::default()
  }
}

#[tokio::test]
async fn legacy_readers_share_one_nip04_prompt_and_keep_both_incoming_and_sent_plaintext_local() {
  let prompt = Prompt::new();
  let store = EventStore::new();
  let cache = Cache::new(4, false);
  let reader = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    event_store: Some(store.clone()),
    signer: Some(prompt.clone()),
    decryption_cache: Some(cache.clone()),
    ..options()
  });
  assert_eq!(reader.pubkey(), signer(1).public_key());
  let a = message(2, 1, "first").await;
  let b = message(1, 2, "second").await;
  let other = message(2, 3, "theirs").await;
  assert!(reader.is_own_message(&a));
  assert!(reader.is_own_message(&b));
  assert!(!reader.is_own_message(&other));
  assert!(incoming(reader.read(other)).next().await.is_none());
  let events = vec![a.clone(), b.clone()];
  for event in &events {
    store.add(event.clone()).unwrap();
  }
  let mut left = incoming(reader.read(a.clone()));
  let mut right = incoming(reader.read(a.clone()));
  let signal = CancellationToken::new();
  let (first, another, second, _) = tokio::join!(biased;left.next(),right.next(),reader.unlock(&b,&signal),async{
    prompt.until(1).await;
    assert_eq!(reader.state(&events).pending,2);
    assert_eq!(reader.read_next(&events,&signal).await.unwrap(),None);
    assert_eq!(prompt.calls(),1);
    prompt.gate.add_permits(2);
  });
  assert_eq!(first, another);
  assert_eq!(first.unwrap().unwrap(), a);
  assert_eq!(second.unwrap().unwrap(), b);
  assert_eq!(prompt.calls(), 2);
  assert_eq!(reader.plaintext(&a.id).as_deref(), Some("first"));
  assert_eq!(reader.plaintext(&b.id).as_deref(), Some("second"));
  assert_eq!(store.get_event(&a.id).unwrap().content, a.content);
  assert_eq!(
    get_encrypted_content(&store.get_cached_event(&a.id).unwrap()),
    Some("first")
  );
  assert_eq!(reader.state(&events).unlocked, 2);
  assert_eq!(cache.writes.load(Ordering::Relaxed), 2);
  let restored = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    decryption_cache: Some(cache.clone()),
    ..options()
  });
  assert_eq!(
    restored.read_next(&events, &signal).await.unwrap(),
    Some(LegacyReadResult::Success(a.clone()))
  );
  restored.restore(&a).await;
  assert_eq!(restored.plaintext(&a.id).as_deref(), Some("first"));
  assert_eq!(cache.writes.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn legacy_failures_report_causes_and_bulk_unlock_skips_until_retry() {
  let reader = LegacyMessageDecryptor::new(options());
  let a = message(2, 1, "first").await;
  let malformed = signed(
    2,
    4,
    10,
    "plain",
    vec![vec!["p".into(), reader.pubkey().into()]],
  )
  .await;
  let unrelated = signed(2, 1, 1, "note", vec![]).await;
  let signal = CancellationToken::new();
  let events = vec![a.clone(), malformed.clone(), unrelated.clone()];
  let mut read = incoming(reader.read(a.clone()));
  assert_eq!(
    read.next().await,
    Some(Err(MessageError::SignerUnavailable))
  );
  assert_eq!(
    reader.failure(&a.id).unwrap().code,
    LegacyMessageFailureCode::SignerUnavailable
  );
  let outcome = reader.read_next(&events, &signal).await.unwrap().unwrap();
  let LegacyReadResult::Failed { event, failure } = outcome else {
    panic!()
  };
  assert_eq!(event, malformed);
  assert_eq!(failure.retry, LegacyRetry::Never);
  assert_eq!(failure.code, LegacyMessageFailureCode::InvalidMessage);
  reader.read_result(&unrelated, &signal).await.unwrap();
  assert_eq!(
    reader.failed_event_ids(),
    [a.id.clone(), malformed.id.clone(), unrelated.id.clone()]
  );
  assert_eq!(reader.read_next(&events, &signal).await.unwrap(), None);
  assert!(!reader.should_unlock(&a));
  reader.unlock_all(&events, &signal).await.unwrap();
  assert_eq!(reader.failure(&a.id).unwrap().attempts, 1);
  assert_eq!(
    reader.unlock(&a, &signal).await,
    Err(MessageError::SignerUnavailable)
  );
  assert_eq!(reader.failure(&a.id).unwrap().attempts, 2);
  let state = rx::latest(reader.observe_state(rx::of(events.clone())))
    .next()
    .await
    .unwrap();
  assert_eq!(
    (state.total, state.unlocked, state.locked, state.pending),
    (3, 0, 3, 0)
  );
  assert_eq!(state.errors[&a.id], MessageError::SignerUnavailable);
  reader.clear_failure(&a.id);
  assert!(reader.should_unlock(&a));
  let good = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    signer: Some(signer(1)),
    ..options()
  });
  let mut corrupt = a.clone();
  corrupt.content = format!("BAD?iv={}", "0".repeat(24));
  corrupt.id = "bad".into();
  good
    .unlock_all(&[corrupt.clone(), a.clone()], &signal)
    .await
    .unwrap();
  assert_eq!(
    good.failure("bad").unwrap().code,
    LegacyMessageFailureCode::DecryptionFailed
  );
  assert_eq!(good.plaintext(&a.id).as_deref(), Some("first"));
  signal.cancel();
  assert_eq!(
    reader.read_result(&a, &signal).await,
    Err(MessageError::Cancelled)
  );
  assert_eq!(
    reader.unlock_all(&events, &signal).await,
    Err(MessageError::Cancelled)
  );
  assert_eq!(
    reader.read_next(&events, &signal).await,
    Err(MessageError::Cancelled)
  );
}

#[tokio::test(start_paused = true)]
async fn abandoned_legacy_cache_reads_do_not_prompt_and_late_success_clears_a_timeout() {
  let cache = Cache::new(0, false);
  let prompt = Prompt::new();
  let reader = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    decryption_cache: Some(cache.clone()),
    signer: Some(prompt.clone()),
    decryption_timeout: Some(Duration::from_secs(2)),
    ..options()
  });
  let a = message(2, 1, "delayed").await;
  let b = message(1, 2, "queued").await;
  let events = [a.clone()];
  let abort = CancellationToken::new();
  let (result, _) = tokio::join!(biased;reader.unlock_all(&events,&abort),async{
    while cache.reads.load(Ordering::Acquire)==0{tokio::task::yield_now().await;}
    abort.cancel();
  });
  assert_eq!(result, Err(MessageError::Cancelled));
  cache.gate.add_permits(3);
  while !reader.0.state.lock().pending.is_empty() {
    tokio::task::yield_now().await;
  }
  assert_eq!(prompt.calls(), 0);
  let signal = CancellationToken::new();
  let (first, second) = tokio::join!(biased;reader.unlock(&a,&signal),reader.unlock(&b,&signal));
  assert_eq!(first, Err(MessageError::Timeout));
  assert_eq!(second, Err(MessageError::Timeout));
  assert_eq!(
    reader.failure(&a.id).unwrap().code,
    LegacyMessageFailureCode::Timeout
  );
  let (joined, _) = tokio::join!(biased;reader.unlock(&a,&signal),async{
    assert_eq!(prompt.calls(),1);
    prompt.gate.add_permits(1);
  });
  assert_eq!(joined.unwrap(), Some(a.clone()));
  while !reader.0.state.lock().pending.is_empty() {
    tokio::task::yield_now().await;
  }
  assert!(reader.failure(&a.id).is_none());
  assert_eq!(prompt.calls(), 1);
  assert_eq!(reader.plaintext(&b.id), None);
}

#[tokio::test(start_paused = true)]
async fn legacy_processing_restores_before_signing_and_surfaces_cache_errors() {
  let a = message(2, 1, "stored").await;
  let b = message(2, 1, "missing").await;
  let errors = Arc::new(Mutex::new(Vec::new()));
  let report = {
    let errors = errors.clone();
    Arc::new(move |e: LegacyReceiverError| errors.lock().push(e)) as LegacyReceiverErrorHandler
  };
  let cache = Cache::new(0, false);
  cache.items.lock().insert(a.id.clone(), "stored".into());
  let reader = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    decryption_cache: Some(cache.clone()),
    ..options()
  });
  let source = || {
    let events = vec![a.clone(), b.clone()];
    rx::cold(move || futures_util::stream::iter(events.clone()))
  };
  let mut empty =
    rx::latest(LegacyMessageDecryptor::new(options()).process(source(), rx::of(false), None));
  assert!(empty.next().await.is_none());
  let unavailable = LegacyMessageDecryptor::new(options());
  let failed = unavailable.process(rx::of(b.clone()), rx::of(true), None);
  let failure = LegacyMessageFailure {
    event_id: b.id.clone(),
    code: LegacyMessageFailureCode::SignerUnavailable,
    cause: MessageError::SignerUnavailable,
    attempts: 1,
    retry: LegacyRetry::Manual,
  };
  assert_eq!(
    rx::first_value_from(failed).await.unwrap(),
    LegacyReadResult::Failed {
      event: b.clone(),
      failure: failure.clone(),
    }
  );
  assert_eq!(unavailable.failure(&b.id), Some(failure));
  let mut timeout =
    rx::latest(reader.process(rx::of(a.clone()), rx::of(false), Some(report.clone())));
  assert!(timeout.next().await.is_none());
  assert_eq!(
    errors.lock().pop().unwrap().operation,
    LegacyReceiverOperation::Cache
  );
  cache.gate.add_permits(4);
  let mut first = rx::latest(reader.process(source(), rx::of(false), Some(report.clone())));
  assert_eq!(
    first.next().await,
    Some(LegacyReadResult::Success(a.clone()))
  );
  assert!(first.next().await.is_none());
  let mut next = rx::bounded(
    reader.process(source(), rx::of(true), Some(report.clone())),
    Capacity::new(4).unwrap(),
  );
  assert_eq!(
    next.next().await.unwrap().unwrap(),
    LegacyReadResult::Success(a.clone())
  );
  assert!(matches!(
    next.next().await.unwrap().unwrap(),
    LegacyReadResult::Failed { .. }
  ));
  assert_eq!(
    errors.lock().pop().unwrap().operation,
    LegacyReceiverOperation::Decrypt
  );
  let broken = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    signer: Some(signer(1)),
    decryption_cache: Some(Cache::new(2, true)),
    on_cache_error: Some(report.clone()),
    ..options()
  });
  assert_eq!(
    broken.unlock(&a, &CancellationToken::new()).await.unwrap(),
    Some(a.clone())
  );
  assert_eq!(errors.lock().len(), 2);
  let burst = rx::from_iter(vec![a; 1024]);
  let mut drained = rx::latest(broken.process(burst, rx::of(false), Some(report)));
  while drained.next().await.is_some() {}
  assert!(
    errors
      .lock()
      .iter()
      .any(|e| e.operation == LegacyReceiverOperation::Read)
  );
}

#[tokio::test]
async fn legacy_pending_capacity_is_bounded_and_restoration_while_queued_avoids_signer_calls() {
  let prompt = Prompt::new();
  let first = message(2, 1, "first").await;
  let second = message(3, 1, "second").await;
  let reader = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    signer: Some(prompt.clone()),
    ..options()
  });
  let active = CancellationToken::new();
  let (a, b, ()) = tokio::join!(
    biased;
    reader.unlock(&first,&active),
    reader.unlock(&second,&active),
    async{
      prompt.until(1).await;
      let mut cached=CachedEvent::from(second.clone());
      crate::helpers::set_encrypted_content_cache(&mut cached,"second".into());
      reader.remember(cached);
      prompt.gate.add_permits(1);
    }
  );
  assert_eq!(a.unwrap(), Some(first.clone()));
  assert_eq!(b.unwrap(), Some(second.clone()));
  assert_eq!(prompt.calls(), 1);
  let reader = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    signer: Some(signer(1)),
    decryption_cache: Some(Cache::new(1, true)),
    ..options()
  });
  assert_eq!(
    reader.unlock(&first, &active).await.unwrap(),
    Some(first.clone())
  );
  // Each ciphertext has a distinct pending key until the cache reader exits.
  let blocked = LegacyMessageDecryptor::new(LegacyMessageDecryptorOptions {
    decryption_cache: Some(Cache::new(0, false)),
    ..options()
  });
  let mut reservations = Vec::new();
  for count in 0..512 {
    let mut ev = first.clone();
    ev.id = format!("{count:064x}");
    reservations.push(blocked.enter(&ev).unwrap());
  }
  assert_eq!(
    blocked.unlock(&second, &active).await,
    Err(MessageError::Busy)
  );
  drop(reservations);
}

use super::super::{
  LegacyConversation, LegacyMessagesClient, LegacyMessagesClientOptions, LegacyReadMessagesOptions,
};
use crate::extra::messages::{MessageOperationOptions, tests::FakePool};

fn clients(
  prompt: Arc<Prompt>,
  cache: Option<Arc<Cache>>,
) -> (LegacyMessagesClient, LegacyConversation, Arc<FakePool>) {
  let pool = Arc::new(FakePool::default());
  let mut options =
    LegacyMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool.clone());
  options.signer = Some(prompt);
  options.decryption_cache = cache.map(|cache| cache as Arc<dyn EncryptedContentCache>);
  options.fallback_relays = vec!["wss://fallback.test".to_owned()];
  options.timeout = Duration::from_millis(10);
  let client = LegacyMessagesClient::new(options).unwrap();
  let chat = client.conversation(&signer(2).public_key()).unwrap();
  (client, chat, pool)
}
async fn eventually(test: impl Fn() -> bool) {
  tokio::time::timeout(Duration::from_secs(3), async {
    while !test() {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap()
}

#[tokio::test]
async fn legacy_watch_restores_without_signing_and_live_mailbox_decryption_is_shared_with_the_inbox()
 {
  let prompt = Prompt::new();
  let cache = Cache::new(8, false);
  let cached = message(2, 1, "saved").await;
  cache.items.lock().insert(cached.id.clone(), "saved".into());
  let (client, chat, pool) = clients(prompt.clone(), Some(cache));
  client.event_store().add(cached.clone()).unwrap();
  let watcher = chat.watch().subscribe_with_callback(drop, drop);
  eventually(|| client.plaintext(&cached.id).is_some()).await;
  assert_eq!(prompt.calls(), 0);
  assert_eq!(
    rx::first_value_from(chat.lifecycle()).await.unwrap(),
    crate::extra::messages::MessageLifecycle::Idle
  );
  client.set_auto_unlock(true).unwrap();
  let inbox = client
    .receiver()
    .receive()
    .subscribe_with_callback(drop, drop);
  eventually(|| pool.updates.receiver_count() == 2).await;
  let owner = client.pubkey();
  let body = signer(2).nip04_encrypt(owner, "fresh").await.unwrap();
  let fresh = signed(
    2,
    4,
    crate::helpers::unix_now(),
    &body,
    vec![vec!["p".into(), owner.into()]],
  )
  .await;
  pool.updates.send(fresh.clone()).unwrap();
  eventually(|| {
    chat
      .decryptor()
      .0
      .state
      .lock()
      .activity
      .get(&fresh.id)
      .is_some_and(|job| job.readers == 2)
  })
  .await;
  assert_eq!(prompt.calls(), 1);
  assert_eq!(
    rx::first_value_from(client.decryption_state())
      .await
      .unwrap()
      .pending,
    1
  );
  prompt.gate.add_permits(1);
  eventually(|| client.plaintext(&fresh.id).is_some()).await;
  assert_eq!(client.plaintext(&fresh.id).as_deref(), Some("fresh"));
  assert_eq!(prompt.calls(), 1);
  assert!(pool.reads.lock().iter().all(|op| op.live));
  drop((inbox, watcher));
  eventually(|| pool.updates.receiver_count() == 0).await;
  let unseen = message(2, 1, "not watched").await;
  client.event_store().add(unseen.clone()).unwrap();
  for _ in 0..5 {
    tokio::task::yield_now().await;
  }
  assert_eq!(client.plaintext(&unseen.id), None);
  assert_eq!(prompt.calls(), 1);
}

#[tokio::test]
async fn legacy_failure_state_excludes_nonstore_events_and_reacts_to_external_plaintext_or_removal()
{
  let prompt = Prompt::new();
  prompt.gate.add_permits(4);
  let (client, chat, _) = clients(prompt.clone(), None);
  // Keep both observers alive through add, failure, helper updates and
  // removal. The timeline batches inserts and removals independently.
  let account = Arc::new(Mutex::new(None));
  let local = Arc::new(Mutex::new(None));
  let latest = account.clone();
  let _account_observer = client.decryption_state().subscribe_with_callback(
    move |state| {
      *latest.lock() = Some(state);
    },
    drop,
  );
  let latest = local.clone();
  let _conversation_observer = chat.decryption_state().subscribe_with_callback(
    move |state| {
      *latest.lock() = Some(state);
    },
    drop,
  );
  let both = |expected: &LegacyDecryptionState| {
    account.lock().as_ref() == Some(expected) && local.lock().as_ref() == Some(expected)
  };
  eventually(|| both(&LegacyDecryptionState::default())).await;
  for how in ["cache", "helper", "remove"] {
    let event = message(2, 1, how).await;
    prompt.reject.lock().push(event.content.clone());
    client.event_store().add(event.clone()).unwrap();
    let mut expected = LegacyDecryptionState {
      total: 1,
      locked: 1,
      ..Default::default()
    };
    eventually(|| both(&expected)).await;
    if how == "remove" {
      let external = message(2, 1, "external").await;
      prompt.reject.lock().push(external.content.clone());
      assert!(
        client
          .unlock(Some(&external), Default::default())
          .await
          .is_err()
      );
      assert!(both(&expected));
    }
    let failure = chat.unlock(Some(&event)).await.unwrap_err();
    assert_eq!(
      failure,
      MessageError::Message(crate::common::helpers::MessageError::Content(
        ContentError::Signer(SignerError::Rejected)
      ))
    );
    expected.errors.insert(event.id.clone(), failure);
    assert!(both(&expected));
    if how != "remove" {
      let mut known = client.event_store().get_cached_event(&event.id).unwrap();
      if how == "cache" {
        let cache = Cache::new(1, false);
        cache
          .items
          .lock()
          .insert(event.id.clone(), "restored".to_owned());
        restore_encrypted_content(&mut known, cache.as_ref())
          .await
          .unwrap();
      } else {
        crate::helpers::set_encrypted_content_cache(&mut known, String::new());
      }
      expected.errors.clear();
      expected.unlocked = 1;
      expected.locked = 0;
      eventually(|| both(&expected)).await;
    }
    assert!(client.event_store().remove(&event));
    eventually(|| both(&LegacyDecryptionState::default())).await;
  }
  assert_eq!(prompt.calls(), 4);
}

#[tokio::test]
async fn legacy_bulk_decryption_continues_after_bad_ciphertexts_and_rejections_without_duplicate_prompts()
 {
  let prompt = Prompt::new();
  prompt.gate.add_permits(4);
  let (client, chat, _) = clients(prompt.clone(), None);
  let a = message(2, 1, "first").await;
  let b = message(2, 1, "second").await;
  let good = message(2, 1, "later").await;
  let bad = signed(
    2,
    4,
    120,
    "missing IV",
    vec![vec!["p".into(), client.pubkey().into()]],
  )
  .await;
  let unrelated = message(2, 3, "private").await;
  client
    .unlock(Some(&unrelated), Default::default())
    .await
    .unwrap();
  assert_eq!(prompt.calls(), 0);
  prompt
    .reject
    .lock()
    .extend([a.content.clone(), b.content.clone()]);
  for event in [&a, &b, &good, &bad] {
    client.event_store().add(event.clone()).unwrap();
  }
  let errors = Arc::new(Mutex::new(Vec::new()));
  let report = errors.clone();
  let _lifetime = chat.errors().subscribe_with_callback(
    move |err| {
      report.lock().push(err);
    },
    drop,
  );
  client.unlock(None, Default::default()).await.unwrap();
  let state = rx::first_value_from(client.decryption_state())
    .await
    .unwrap();
  assert_eq!(
    (state.total, state.unlocked, state.locked, state.pending),
    (4, 1, 3, 0)
  );
  assert_eq!(state.errors.len(), 3);
  assert_eq!(state.errors[&bad.id], MessageError::InvalidMessage);
  assert_eq!(client.plaintext(&good.id).as_deref(), Some("later"));
  chat.unlock(None).await.unwrap();
  assert_eq!(prompt.calls(), 3);
  assert!(errors.lock().is_empty());
  prompt.reject.lock().clear();
  client.retry_decryption(&a).await.unwrap();
  assert_eq!(
    rx::first_value_from(chat.decryption_state())
      .await
      .unwrap()
      .errors
      .len(),
    2
  );
  assert_eq!(prompt.calls(), 4);
}

#[tokio::test]
async fn shared_legacy_failures_survive_remounts_and_clear_only_when_retries_succeed() {
  for source in ["auto", "bulk", "explicit", "reader"] {
    let prompt = Prompt::new();
    let (client, chat, _) = clients(prompt.clone(), None);
    let event = message(2, 1, "recovered").await;
    client.event_store().add(event.clone()).unwrap();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let report = errors.clone();
    let _hold = chat.errors().subscribe_with_callback(
      move |err| {
        report.lock().push(err);
      },
      drop,
    );
    prompt.reject.lock().push(event.content.clone());
    prompt.gate.add_permits(1);
    match source {
      "auto" => {
        chat.set_auto_unlock(true).unwrap();
        let _viewport = chat.watch().subscribe_with_callback(drop, drop);
        eventually(|| chat.decryptor().failure(&event.id).is_some()).await;
      }
      "bulk" => client.unlock(None, Default::default()).await.unwrap(),
      "reader" => {
        let mut history = incoming(client.read_messages(LegacyReadMessagesOptions {
          history: true,
          ..Default::default()
        }));
        assert!(history.next().await.is_none());
      }
      _ => assert!(chat.unlock(Some(&event)).await.is_err()),
    }
    let state = rx::first_value_from(chat.decryption_state()).await.unwrap();
    assert_eq!(state.errors.len(), 1);
    let mut remount = rx::latest(chat.decryption_state());
    assert_eq!(remount.next().await.unwrap().errors, state.errors);
    prompt.reject.lock().clear();
    let (result, ()) = tokio::join!(client.retry_decryption(&event), async {
      prompt.until(2).await;
      let pending = rx::first_value_from(chat.decryption_state()).await.unwrap();
      assert_eq!(pending.pending, 1);
      assert_eq!(pending.errors, state.errors);
      prompt.gate.add_permits(1);
    });
    result.unwrap();
    let settled = rx::first_value_from(client.decryption_state())
      .await
      .unwrap();
    assert!(settled.errors.is_empty());
    assert_eq!((settled.unlocked, settled.pending), (1, 0));
    assert!(errors.lock().is_empty());
  }
}

#[tokio::test]
async fn legacy_readers_share_loaded_pending_counts_while_cache_hits_bypass_the_signer_queue() {
  let prompt = Prompt::new();
  let cache = Cache::new(8, false);
  let (client, chat, _) = clients(prompt.clone(), Some(cache.clone()));
  let a = message(2, 1, "first").await;
  let b = message(2, 1, "nonstore").await;
  let cached = message(2, 1, "cached").await;
  cache
    .items
    .lock()
    .insert(cached.id.clone(), "cached".into());
  client.event_store().add(a.clone()).unwrap();
  let mut history = incoming(client.read_messages(LegacyReadMessagesOptions {
    history: true,
    ..Default::default()
  }));
  let (first, second, ()) = tokio::join!(history.next(), chat.unlock(Some(&a)), async {
    prompt.until(1).await;
    eventually(|| {
      chat
        .decryptor()
        .0
        .state
        .lock()
        .activity
        .get(&a.id)
        .is_some_and(|job| job.readers == 2)
    })
    .await;
    let (other, ()) = tokio::join!(client.unlock(Some(&b), Default::default()), async {
      eventually(|| chat.decryptor().has_readers(&b.id)).await;
      assert_eq!(
        rx::first_value_from(chat.decryption_state())
          .await
          .unwrap()
          .pending,
        1
      );
      assert_eq!(
        rx::first_value_from(client.decryption_state())
          .await
          .unwrap()
          .pending,
        1
      );
      client
        .unlock(Some(&cached), Default::default())
        .await
        .unwrap();
      assert_eq!(client.plaintext(&cached.id).as_deref(), Some("cached"));
      assert_eq!(prompt.calls(), 1);
      prompt.gate.add_permits(2);
    });
    other.unwrap();
  });
  assert_eq!(first.unwrap().unwrap(), a);
  second.unwrap();
  assert_eq!(client.plaintext(&b.id).as_deref(), Some("nonstore"));
  assert_eq!(prompt.calls(), 2);
  let state = rx::first_value_from(chat.decryption_state()).await.unwrap();
  assert_eq!((state.total, state.unlocked, state.pending), (1, 1, 0));
}

#[tokio::test]
async fn legacy_queue_skips_cancelled_requests_and_continues_after_a_rejected_prompt() {
  for dispose in [true, false] {
    let prompt = Prompt::new();
    let (client, chat, _) = clients(prompt.clone(), None);
    let first = message(2, 1, "reject").await;
    let skip = message(2, 1, "cancelled").await;
    let next = message(3, 1, "next").await;
    client.event_store().add(skip.clone()).unwrap();
    prompt.reject.lock().push(first.content.clone());
    let signal = CancellationToken::new();
    let (failed, ()) = tokio::join!(client.unlock(Some(&first), Default::default()), async {
      prompt.until(1).await;
      let (skipped, result, ()) = tokio::join!(biased;
      chat.unlock_with_options(Some(&skip),MessageOperationOptions{signal:signal.clone()}),
      client.unlock(Some(&next),Default::default()),
      async{
        eventually(||chat.decryptor().has_readers(&skip.id) && chat.decryptor().has_readers(&next.id)).await;
        if dispose {chat.dispose();}else{signal.cancel();}
        eventually(||!chat.decryptor().has_readers(&skip.id)).await;
        assert_eq!(prompt.calls(),1);
        prompt.gate.add_permits(2);
      });
      assert_eq!(skipped, Err(MessageError::Cancelled));
      result.unwrap();
    });
    assert!(failed.is_err());
    assert_eq!(prompt.calls(), 2);
    assert_eq!(client.plaintext(&skip.id), None);
    assert_eq!(client.plaintext(&next.id).as_deref(), Some("next"));
    let state = rx::first_value_from(client.decryption_state())
      .await
      .unwrap();
    assert!(state.errors.is_empty());
    assert_eq!(state.pending, 0);
  }
}

#[tokio::test]
async fn unsubscribing_a_legacy_reader_abandons_waiting_messages_and_replay_starts_fresh() {
  let prompt = Prompt::new();
  let (client, chat, _) = clients(prompt.clone(), None);
  let first = message(2, 1, "first").await;
  let second = message(2, 1, "second").await;
  let reader = client
    .read_messages(Default::default())
    .subscribe_with_callback(drop, drop);
  client.event_store().add(first.clone()).unwrap();
  eventually(|| prompt.calls() == 1).await;
  client.event_store().add(second.clone()).unwrap();
  drop(reader);
  eventually(|| !chat.decryptor().has_readers(&first.id)).await;
  prompt.gate.add_permits(1);
  eventually(|| client.plaintext(&first.id).is_some()).await;
  assert_eq!(client.plaintext(&second.id), None);
  assert_eq!(prompt.calls(), 1);
  prompt.gate.add_permits(1);
  let mut replay = incoming(client.read_messages(LegacyReadMessagesOptions {
    history: true,
    ..Default::default()
  }));
  assert!(replay.next().await.unwrap().is_ok());
  assert!(replay.next().await.unwrap().is_ok());
  assert!(replay.next().await.is_none());
  assert_eq!(prompt.calls(), 2);
}

#[tokio::test]
async fn stopping_or_dropping_a_legacy_watch_during_restoration_prevents_a_late_prompt() {
  for stop in [true, false] {
    let cache = Cache::new(0, false);
    let prompt = Prompt::new();
    let (client, chat, _) = clients(prompt.clone(), Some(cache.clone()));
    let event = message(2, 1, "cancel").await;
    client.event_store().add(event.clone()).unwrap();
    chat.set_auto_unlock(true).unwrap();
    let watcher = chat.watch().subscribe_with_callback(drop, drop);
    eventually(|| cache.reads.load(Ordering::Acquire) == 1).await;
    if stop {
      chat.stop();
    } else {
      drop(watcher);
    }
    eventually(|| !chat.decryptor().has_readers(&event.id)).await;
    cache.gate.add_permits(1);
    eventually(|| chat.decryptor().0.state.lock().pending.is_empty()).await;
    assert_eq!(prompt.calls(), 0);
    let state = rx::first_value_from(chat.decryption_state()).await.unwrap();
    assert!(state.errors.is_empty());
    assert_eq!(state.pending, 0);
  }
}

#[tokio::test(start_paused = true)]
async fn late_signer_success_clears_a_legacy_timeout_without_another_subscriber() {
  let prompt = Prompt::new();
  let (client, chat, _) = clients(prompt.clone(), None);
  let event = message(2, 1, "late").await;
  client.event_store().add(event.clone()).unwrap();
  assert_eq!(chat.unlock(Some(&event)).await, Err(MessageError::Timeout));
  assert_eq!(
    rx::first_value_from(chat.decryption_state())
      .await
      .unwrap()
      .errors[&event.id],
    MessageError::Timeout
  );
  prompt.gate.add_permits(1);
  while !chat.decryptor().0.state.lock().pending.is_empty() {
    tokio::task::yield_now().await;
  }
  let settled = rx::first_value_from(client.decryption_state())
    .await
    .unwrap();
  assert!(settled.errors.is_empty());
  assert_eq!((settled.unlocked, settled.pending), (1, 0));
}

#[tokio::test]
async fn legacy_cache_hydration_recovers_after_errors_and_preserves_live_observation() {
  use crate::loaders::{self, CacheEmission, LoaderError};
  let pool = Arc::new(FakePool::default());
  let cached = message(2, 1, "cached").await;
  let cache = Cache::new(8, false);
  cache
    .items
    .lock()
    .insert(cached.id.clone(), "cached".into());
  let prompt = Prompt::new();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let mut options =
    LegacyMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool.clone());
  options.signer = Some(prompt.clone());
  options.fallback_relays = vec!["wss://fallback.test".to_owned()];
  options.decryption_cache = Some(cache);
  let attempts = Arc::new(AtomicUsize::new(0));
  let event = cached.clone();
  let calls = attempts.clone();
  options.cache_request = Some(Arc::new(move |_| {
    match calls.fetch_add(1, Ordering::Relaxed) {
      0 | 2 => rx::throw_error(LoaderError::Request("storage offline".into())),
      _ => loaders::values(vec![
        CacheEmission::Event(event.clone()),
        CacheEmission::Release,
      ]),
    }
  }));
  let client = LegacyMessagesClient::new(options).unwrap();
  let mut status = rx::latest(client.cache_error());
  let _mailbox = client.mailbox_errors().subscribe_with_callback(drop, drop);
  assert_eq!(status.next().await, Some(None));
  client.start().unwrap();
  assert!(status.next().await.unwrap().is_some());
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert!(
    client
      .load_history_status(Default::default())
      .await
      .unwrap()
      .done
  );
  assert_eq!(status.next().await, Some(None));
  eventually(|| client.plaintext(&cached.id).is_some()).await;
  assert_eq!(prompt.calls(), 0);
  let chat = client.conversation(&cached.pubkey).unwrap();
  let reports = errors.clone();
  let _hold = chat.errors().subscribe_with_callback(
    move |e| {
      reports.lock().push(e.operation);
    },
    drop,
  );
  chat.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 4).await;
  assert_eq!(attempts.load(Ordering::Acquire), 2);
  assert!(chat.load_history(Default::default()).await.unwrap().done);
  assert_eq!(
    *errors.lock(),
    [crate::extra::messages::MessageClientOperation::Restore]
  );
  assert_eq!(prompt.calls(), 0);
  client.stop();
  let mut options =
    LegacyMessagesClientOptions::new(signer(1).public_key(), EventStore::new(), pool);
  let offline = Cache::new(4, true);
  options.decryption_cache = Some(offline.clone());
  let client = LegacyMessagesClient::new(options).unwrap();
  let chat = client.conversation(&cached.pubkey).unwrap();
  let errors = Arc::new(Mutex::new(Vec::new()));
  let reports = errors.clone();
  let _report = client.receiver().errors().subscribe_with_callback(
    move |error| {
      reports.lock().push(error);
    },
    drop,
  );
  client.event_store().add(cached.clone()).unwrap();
  let _last = chat.last_message().subscribe_with_callback(drop, drop);
  eventually(|| !errors.lock().is_empty()).await;
  assert_eq!(errors.lock()[0].operation, LegacyReceiverOperation::Cache);
  assert_eq!(
    errors.lock()[0].event_id.as_deref(),
    Some(cached.id.as_str())
  );
}

#[tokio::test]
async fn legacy_start_is_shared_and_waits_for_explicit_unlock_across_restarts() {
  let prompt = Prompt::new();
  prompt.gate.add_permits(1);
  let (client, _, pool) = clients(prompt.clone(), None);
  let event = message(2, 1, "stored").await;
  client.event_store().add(event.clone()).unwrap();
  client.start().unwrap();
  client.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert_eq!(prompt.calls(), 0);
  assert_eq!(pool.reads.lock().len(), 2);
  client.set_auto_unlock(true).unwrap();
  eventually(|| client.plaintext(&event.id).is_some()).await;
  assert_eq!(prompt.calls(), 1);
  client.stop();
  eventually(|| pool.updates.receiver_count() == 0).await;
  client.start().unwrap();
  eventually(|| pool.updates.receiver_count() == 2).await;
  assert_eq!(pool.reads.lock().len(), 4);
  assert_eq!(prompt.calls(), 1);
  client.dispose();
}
