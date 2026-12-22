//! The app retains just the public identity after a successful pairing.

use iced::{Task, task, widget::qr_code};
use tokio::sync::oneshot;

use crate::{Message, signer};

#[derive(Default)]
pub struct Login {
  pub npub: String,
  pub bunker: String,
  pub remote: bool,
  pub error: Option<String>,
  pub pairing: Option<(String, qr_code::Data)>,
  request: Option<task::Handle>,
}

impl Login {
  pub fn waiting(&self) -> bool {
    self.request.is_some()
  }

  pub fn start(&mut self, id: u64, pasted: bool) -> Task<Message> {
    self.request = None;
    self.remote = true;
    self.error = None;
    self.pairing = None;
    let bunker = pasted.then(|| std::mem::take(&mut self.bunker));
    let (send, receive) = oneshot::channel();
    let (task, handle) = Task::batch([
      Task::perform(receive, move |link| Message::Pairing(id, link.ok())),
      Task::perform(signer::connect(bunker, send), move |result| {
        Message::Signed(id, result)
      }),
    ])
    .abortable();
    // Back, Retry, pasting a different link and closing the app cancel the signer.
    self.request = Some(handle.abort_on_drop());
    task
  }

  pub fn show_pairing(&mut self, uri: String) {
    match qr_code::Data::new(&uri) {
      Ok(code) => self.pairing = Some((uri, code)),
      Err(_) => self.fail("This pairing link is too large to scan. Use a bunker link.".into()),
    }
  }

  pub fn fail(&mut self, error: String) {
    self.request = None;
    self.pairing = None;
    self.error = Some(error);
  }
}
