//! A private, signed Nostr network for the example's offline mode.

mod relay;

use std::{
  net::SocketAddr,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
};

use futures_util::{TryFutureExt, future::ready};
use rustic_applesauce::{
  Event,
  common::factories::{ContactsFactory, NoteFactory},
  factory::{EventFactory, MailboxesFactory, ProfileFactory},
  helpers::unix_now,
  signers::PrivateKeySigner,
};
use tokio::{net::TcpListener, sync::oneshot};

use crate::{
  model::Source,
  sample::{LIVE, PEOPLE, POSTS},
};
use relay::Relay;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const PATHS: [&str; 5] = ["/cedar", "/harbor", "/summit", "/grove", "/dawn"];

// Each pair indexes PATHS. The last author relies on the reader's fallback.
const OUTBOXES: [&[usize]; 13] = [
  &[0],
  &[0, 1],
  &[0, 2],
  &[0, 3],
  &[0, 4],
  &[0, 1],
  &[0, 2],
  &[1, 2],
  &[1, 3],
  &[1, 4],
  &[2, 3],
  &[3, 4],
  &[],
];

pub struct Fixture {
  pub source: Source,
  authors: Vec<Arc<PrivateKeySigner>>,
  relays: Arc<[Relay; PATHS.len()]>,
  next: AtomicUsize,
  _shutdown: oneshot::Sender<()>,
}

pub async fn start() -> std::io::Result<Fixture> {
  let network = TcpListener::bind("127.0.0.1:0").await.and_then(|listener| {
    listener
      .local_addr()
      .map(|address| Fixture::new(listener, address))
  });
  ready(network)
    .and_then(|fixture| async move {
      fixture.seed(unix_now()).await;
      Ok(fixture)
    })
    .await
}

impl Fixture {
  fn new(listener: TcpListener, address: SocketAddr) -> Self {
    let allowed: Vec<_> = PATHS
      .iter()
      .map(|path| format!("ws://{address}{path}"))
      .collect();
    // Publicly known sample keys. Never use these identities on a real network.
    let mut authors = Vec::with_capacity(PEOPLE.len());
    for index in 1..=PEOPLE.len() {
      let signer = PrivateKeySigner::from_bytes(&[index as u8; 32]).expect("valid sample key");
      authors.push(Arc::new(signer));
    }
    let source = Source {
      pubkey: authors[0].public_key(),
      lookup: vec![allowed[0].clone()],
      allowed,
    };
    let relays = Arc::new(std::array::from_fn(|_| Relay::new()));
    let (shutdown, stopping) = oneshot::channel();
    tokio::spawn(relay::serve(listener, relays.clone(), stopping));
    Self {
      source,
      authors,
      _shutdown: shutdown,
      relays,
      next: AtomicUsize::new(0),
    }
  }

  async fn sign<K>(&self, author: usize, draft: EventFactory<K>) -> Event {
    draft
      .sign_with(self.authors[author].clone())
      .await
      .expect("static sample template and local signing key")
  }

  async fn seed(&self, now: u64) {
    let lookup = &self.relays[0];
    let mut contacts = ContactsFactory::create();
    for author in &self.authors[1..] {
      contacts = contacts.add_contact(author.public_key(), None);
    }
    lookup.insert(self.sign(0, contacts).await);

    let urls = &self.source.allowed;
    for (i, &(name, about, picture)) in PEOPLE.iter().enumerate() {
      let profile = ProfileFactory::create()
        .name(name)
        .about(about)
        .picture(picture);
      lookup.insert(self.sign(i, profile).await);

      let mut list = MailboxesFactory::create().outboxes(OUTBOXES[i].iter().map(|&r| &urls[r]));
      // These read-only relays must not attract any requests for notes.
      if i == 1 {
        list = list.add_inbox(&urls[4]);
      } else if OUTBOXES[i].is_empty() {
        list = list.add_inbox(&urls[1]);
      }
      lookup.insert(self.sign(i, list).await);
    }

    // Sign oldest first so the two replies can name their parent's event ID.
    let mut previous: Option<Event> = None;
    for (i, &(author, age, body)) in POSTS.iter().enumerate().rev() {
      let note = match (i, &previous) {
        (4 | 8, Some(parent)) => NoteFactory::reply(parent, body),
        _ => NoteFactory::create(body),
      };
      previous = Some(self.publish(author, note.created(now - age)).await);
    }
  }

  async fn publish(&self, author: usize, draft: NoteFactory) -> Event {
    let note = self.sign(author, draft).await;
    let relays = match OUTBOXES[author] {
      [] => &[0][..],
      outboxes => outboxes,
    };
    for &relay in relays {
      self.relays[relay].insert(note.clone());
    }
    note
  }

  pub async fn post(&self) -> Event {
    self.post_at(unix_now()).await
  }

  pub async fn post_at(&self, created_at: u64) -> Event {
    let index = self.next.fetch_add(1, Ordering::Relaxed);
    let (author, body) = LIVE[index % LIVE.len()];
    // Keep repeated sample messages distinct even within the same second.
    let note = NoteFactory::create(body).modify_public_tags(move |tags| {
      tags.push(vec!["sequence".into(), index.to_string()]);
    });
    self.publish(author, note.created(created_at)).await
  }

  #[cfg(test)]
  pub async fn many_contacts(&self) {
    // Each batch of 100 contains four real profiles and some missing ones.
    let mut keys: Vec<_> = (1..=305).map(|id| format!("{id:064x}")).collect();
    for (slot, author) in keys.iter_mut().step_by(25).zip(&self.authors[1..]) {
      *slot = author.public_key();
    }
    let list = ContactsFactory::create()
      .created(unix_now() + 1)
      .modify_public_tags(move |tags| {
        tags.extend(keys.iter().map(|key| vec!["p".into(), key.clone()]));
        tags.push(tags[0].clone());
      });
    self.relays[0].insert(self.sign(0, list).await);
  }

  #[cfg(test)]
  pub async fn idle(&self) {
    for relay in self.relays.iter() {
      relay.idle().await;
    }
  }
}
