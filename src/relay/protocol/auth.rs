use super::{
  Event, ParentSignal, PublishAck, Relay, RelayAuthState, RelayAuthenticateOptions,
  RelayClientError, RelayEvent, RelayOperation, StreamError, TypedRelaySocket, client::single,
  state::unix_ms,
};
use async_trait::async_trait;
use futures_util::StreamExt;
use std::sync::Arc;
use std::time::Duration;

pub type AuthTemplate = crate::factory::EventTemplate;

#[async_trait]
pub trait AuthSigner: Send + Sync {
  async fn sign_auth(&self, template: AuthTemplate) -> Result<Event, String>;
}

#[async_trait]
impl<F, Fut> AuthSigner for F
where
  F: Fn(AuthTemplate) -> Fut + Send + Sync,
  Fut: Future<Output = Result<Event, String>> + Send,
{
  async fn sign_auth(&self, template: AuthTemplate) -> Result<Event, String> {
    self(template).await
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  pub async fn authenticate_with_signer(
    &self,
    signer: &dyn crate::signers::Signer,
    options: RelayAuthenticateOptions,
  ) -> Result<PublishAck, RelayClientError<S::ParentEvent>> {
    self
      .authenticate(
        &|template| async move {
          signer
            .sign_event(template)
            .await
            .map_err(|error| error.to_string())
        },
        options,
      )
      .await
  }

  pub fn auth(&self, event: Event) -> RelayOperation<PublishAck, S::ParentEvent> {
    let relay = self.clone();
    single(move || {
      let relay = relay.clone();
      let event = event.clone();
      async move {
        let (connection, challenge) = relay
          .runtime
          .current(|s| (s.connection.clone(), s.status.challenge.clone()));
        relay.auth_exchange(event, connection, challenge).await
      }
    })
  }

  async fn auth_exchange(
    &self,
    event: Event,
    connection: Arc<()>,
    challenge: Option<String>,
  ) -> Result<PublishAck, RelayClientError<S::ParentEvent>> {
    let attempt = Arc::new(());
    let key = event.pubkey.clone();
    let pending = RelayAuthState {
      event: event.clone(),
      response: None,
    };
    self.runtime.change_status(|s| {
      if s.closed {
        return false;
      }
      s.latest = Some(pending.clone());
      s.latest_attempt = Some(attempt.clone());
      s.attempts.insert(key.clone(), attempt.clone());
      if !s.status.authenticated_pubkeys.contains(&key) {
        s.auth_order.retain(|pubkey| pubkey != &key);
        s.auth_order.push(key.clone());
        s.status.authentications.insert(key.clone(), pending);
      }
      true
    });

    // NIP-01 OK is correlated solely by event id. Two deterministic signatures
    // of the same draft must not consume the same verdict.
    let turn = self.runtime.turn(&event.id);
    let _turn = turn.lock().await;
    self.wait_ready().await?;
    let mut events = self.observed_events();
    let fresh = self.runtime.current(|s| {
      Arc::ptr_eq(&s.connection, &connection)
        && (challenge.is_none() || s.status.challenge == challenge)
    });
    if !fresh {
      self
        .runtime
        .log
        .auth_step("Withholding stale AUTH after a connection or challenge change");
      return Err(RelayClientError::AuthChallengeStale);
    }
    let response = self
      .exchange(&mut events, &event, true, self.options().event_timeout)
      .await?;
    self.runtime.log.verdict(&key, &response);
    self.runtime.change_status(|s| {
      if !Arc::ptr_eq(&s.connection, &connection) {
        return false;
      }
      let accepted = s.status.authenticated_pubkeys.contains(&key);
      let current = s
        .attempts
        .get(&key)
        .is_some_and(|last| Arc::ptr_eq(last, &attempt));
      let auth = RelayAuthState {
        event,
        response: Some(response.clone().from_relay(&s.status.url)),
      };
      if response.accepted || (!accepted && current) {
        s.status.authentications.insert(key.clone(), auth.clone());
      }
      if response.accepted && !accepted {
        // The TS authentication record enumerates in insertion order, even
        // when replies for different identities arrive in reverse order.
        s.status.authenticated_pubkeys = s
          .auth_order
          .iter()
          .filter(|pubkey| {
            s.status
              .authentications
              .get(*pubkey)
              .and_then(|state| state.response.as_ref())
              .is_some_and(|ack| ack.ok)
          })
          .cloned()
          .collect();
        s.status.authenticated_as = s.status.authenticated_pubkeys.last().cloned();
        s.status.authenticated = true;
      }
      if s
        .latest_attempt
        .as_ref()
        .is_some_and(|last| Arc::ptr_eq(last, &attempt))
      {
        s.latest = Some(auth);
      }
      true
    });
    Ok(response)
  }

  pub async fn authenticate(
    &self,
    signer: &dyn AuthSigner,
    options: RelayAuthenticateOptions,
  ) -> Result<PublishAck, RelayClientError<S::ParentEvent>> {
    let operation = async {
      if options.timeout == Some(Duration::ZERO) {
        return Err(RelayClientError::AuthChallengeTimeout(Duration::ZERO));
      }
      let mut changes = 0;
      loop {
        self
          .runtime
          .log
          .auth_step("Waiting for NIP-42 authentication challenge");
        self.wait_ready().await?;
        // Hold one demand lease through signing and transfer to the verdict
        // listener. Rebuild the lease when a queued candidate goes stale.
        let mut input = self.observed_events();
        let prepare = async {
          let mut challenges = self.runtime.changes(|s| s.status.challenge.clone());
          let challenge = loop {
            match challenges.next().await {
              Some(Some(challenge)) => break challenge,
              Some(None) => {}
              None => return Err(RelayClientError::Cancelled),
            }
          };
          let connection = self.runtime.current(|s| s.connection.clone());
          let template = AuthTemplate {
            kind: 22242,
            created_at: unix_ms() / 1000,
            tags: vec![
              vec!["relay".to_owned(), self.url().to_owned()],
              vec!["challenge".to_owned(), challenge.clone()],
            ],
            content: String::new(),
          };
          self
            .runtime
            .log
            .auth_step("Signing AUTH event, waiting on signer");
          let event = signer
            .sign_auth(template)
            .await
            .map_err(RelayClientError::Signer)?;
          Ok((event, connection, challenge))
        };
        tokio::pin!(prepare);
        let (event, connection, challenge) = loop {
          tokio::select! {
            incoming = input.next() => match incoming {
              Some(RelayEvent::Parent(parent)) => {
                if let Some(StreamError::Lagged { missed }) = parent.stream_error() {
                  return Err(RelayClientError::Lagged { missed });
                }
                if parent.terminal() {
                  return Err(RelayClientError::Transport(parent));
                }
              }
              Some(_) => {}
              None => return Err(RelayClientError::ReplyViewExhausted),
            },
            candidate = &mut prepare => break candidate?,
          }
        };
        // Once queued, only the exchange owning the wire write may consume
        // its transport failure. Later waiters must re-check their challenge
        // against the new connection before dispatching.
        if self.challenge().as_ref() == Some(&challenge) {
          match self.auth_exchange(event, connection, Some(challenge)).await {
            Err(RelayClientError::AuthChallengeStale) => {}
            result => return result,
          }
        }
        self
          .runtime
          .log
          .auth_step("Discarding stale AUTH candidate after a challenge change");
        if changes >= options.challenge_retries {
          return Err(RelayClientError::AuthChallengeChanged);
        }
        changes += 1;
      }
    };
    let result = tokio::select! {
      biased;
      _ = options.signal.cancelled() => Err(RelayClientError::Cancelled),
      result = async {
        if let Some(timeout) = options.timeout {
          tokio::time::timeout(timeout, operation).await
            .unwrap_or(Err(RelayClientError::AuthChallengeTimeout(timeout)))
        } else {
          operation.await
        }
      } => result,
    };
    match &result {
      Err(RelayClientError::AuthChallengeTimeout(_)) => {
        self.runtime.log.auth_step("Timed out AUTH operation")
      }
      Err(RelayClientError::Cancelled) => self.runtime.log.auth_step("Cancelled AUTH operation"),
      _ => {}
    }
    result
  }
}
