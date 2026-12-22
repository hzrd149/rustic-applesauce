use super::{ClientMessage, PublishAck};
use crate::logger::{LogValue, Logger};
use crate::relay::support::{AUTH_LOG_TEXT_LIMIT, describe_wire_request, truncate_for_log};

pub(super) struct RelayLog {
  session: Logger,
  pub auth: Logger,
}

// Prepare diagnostics while applying a transition, then emit them outside
// the state and transport locks. A custom logger may inspect the relay.
pub(super) enum ConnectionLog {
  Open,
  Close { accepted: usize, challenge: bool },
  Challenge(String),
}

impl RelayLog {
  pub fn new(root: &Logger, url: &str) -> Self {
    let relay = root.extend("Relay");
    Self {
      session: relay.extend(url),
      auth: relay.extend("auth").extend(url),
    }
  }

  pub fn connection(&self, change: ConnectionLog) {
    match change {
      ConnectionLog::Open => self.session.log(&[LogValue::from("Connected")]),
      ConnectionLog::Close {
        accepted,
        challenge,
      } => {
        self.session.log(&[LogValue::from("Disconnected")]);
        if accepted > 0 {
          let held = if challenge {
            " and the held challenge"
          } else {
            ""
          };
          self.auth.log(&[LogValue::from(&format!(
            "Invalidating auth state on reset: dropping {accepted} authenticated pubkey(s){held}"
          ))]);
        }
      }
      ConnectionLog::Challenge(challenge) => {
        self.auth.log(&[LogValue::from(&format!(
          "Relay sent NIP-42 auth challenge: {challenge}"
        ))]);
      }
    }
  }

  pub fn auth_step(&self, text: &str) {
    self.auth.log(&[LogValue::from(text)]);
  }

  pub fn refused(&self, request: &ClientMessage, reason: &str) -> Option<String> {
    if self.auth.enabled() {
      let description = describe_wire_request(request);
      let reason = truncate_for_log(reason, AUTH_LOG_TEXT_LIMIT);
      self.auth_step(&format!(
        "Relay refused {description} — authentication required: {reason}"
      ));
      return Some(description);
    }
    None
  }

  pub fn sent(&self, pubkey: &str) {
    if self.auth.enabled() {
      let pubkey = truncate_for_log(pubkey, AUTH_LOG_TEXT_LIMIT);
      self.auth.log(&[LogValue::from(&format!(
        "Sending AUTH event for pubkey {pubkey}"
      ))]);
    }
  }

  pub fn verdict(&self, pubkey: &str, response: &PublishAck) {
    if self.auth.enabled() {
      let pubkey = truncate_for_log(pubkey, AUTH_LOG_TEXT_LIMIT);
      let verdict = if response.accepted {
        "accepted"
      } else {
        "rejected"
      };
      let message = truncate_for_log(&response.message, AUTH_LOG_TEXT_LIMIT);
      self.auth.log(&[LogValue::from(&format!(
        "Relay {verdict} AUTH for {pubkey}: {message}"
      ))]);
    }
  }
}
