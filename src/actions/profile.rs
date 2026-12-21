use serde_json::Value;

use super::{Action, ActionError, edit::*};
use crate::{
  common::factories::{BlossomServerListFactory, ContactsFactory, Values},
  factory::{MailboxesFactory, ProfileFactory},
  helpers::ProfilePointer,
};

pub fn create_profile(content: Value) -> Action {
  edit(Target::Current(0, None), Route::Default, move |event| {
    fresh(event, "Profile already exists")?;
    send(ProfileFactory::create().r#override(content.clone()))
  })
}

pub fn update_profile(content: Value) -> Action {
  update(0, move |event| {
    let profile = event.ok_or(ActionError::Invalid("Unable to find profile metadata"))?;
    send(ProfileFactory::modify(profile)?.update(content.clone()))
  })
}

pub fn create_mailboxes(inboxes: Vec<String>, outboxes: Vec<String>) -> Action {
  edit(
    Target::Current(10002, None),
    Route::Mailboxes { include_old: false },
    move |event| {
      fresh(event, "Mailbox event already exists")?;
      let mut factory = MailboxesFactory::create();
      for inbox in &inboxes {
        factory = factory.add_inbox(inbox);
      }
      for outbox in &outboxes {
        factory = factory.add_outbox(outbox);
      }
      send(factory)
    },
  )
}

fn mailbox(relays: Values, add: bool, inbox: bool) -> Action {
  edit(
    Target::Current(10002, None),
    Route::Mailboxes { include_old: add },
    move |event| {
      let mut factory = match event {
        Some(event) => MailboxesFactory::modify(event)?,
        None if add => MailboxesFactory::create(),
        None => return Ok(None),
      };
      for relay in &relays.0 {
        factory = match (inbox, add) {
          (true, true) => factory.add_inbox(relay),
          (true, false) => factory.remove_inbox(relay),
          (false, true) => factory.add_outbox(relay),
          (false, false) => factory.remove_outbox(relay),
        };
      }
      send(factory)
    },
  )
}

pub fn add_inbox_relay(relays: impl Into<Values>) -> Action {
  mailbox(relays.into(), true, true)
}
pub fn remove_inbox_relay(relays: impl Into<Values>) -> Action {
  mailbox(relays.into(), false, true)
}
pub fn add_outbox_relay(relays: impl Into<Values>) -> Action {
  mailbox(relays.into(), true, false)
}
pub fn remove_outbox_relay(relays: impl Into<Values>) -> Action {
  mailbox(relays.into(), false, false)
}

pub fn new_contacts(pointers: Vec<ProfilePointer>) -> Action {
  create_list(3, "Contact list already exists", move || {
    let mut factory = ContactsFactory::create();
    for pointer in &pointers {
      factory = factory.add_contact(pointer.clone(), None);
    }
    send(factory)
  })
}

pub fn follow_user(pointer: impl Into<ProfilePointer>) -> Action {
  let pointer = pointer.into();
  update(3, move |event| {
    let factory = upsert(event, ContactsFactory::create);
    send(factory.add_contact(pointer.clone(), None))
  })
}

pub fn unfollow_user(pointer: impl Into<ProfilePointer>) -> Action {
  let pointer = pointer.into();
  update(3, move |event| {
    let factory = upsert(event, ContactsFactory::create);
    send(factory.remove_contact(pointer.clone()))
  })
}

pub fn new_blossom_servers(servers: Vec<String>) -> Action {
  edit(
    Target::Local(10063),
    Route::OutboxesAfterSigning,
    move |event| {
      fresh(event, "Blossom servers event already exists")?;
      let mut factory = BlossomServerListFactory::create();
      for server in &servers {
        factory = factory.add_server(server);
      }
      send(factory)
    },
  )
}

fn blossom(servers: Values, add: bool) -> Action {
  update(10063, move |event| {
    let mut factory = upsert(event, BlossomServerListFactory::create);
    for server in &servers.0 {
      factory = if add {
        factory.add_server(server)
      } else {
        factory.remove_server(server)
      };
    }
    send(factory)
  })
}

pub fn add_blossom_server(servers: impl Into<Values>) -> Action {
  blossom(servers.into(), true)
}
pub fn remove_blossom_server(servers: impl Into<Values>) -> Action {
  blossom(servers.into(), false)
}

pub fn set_default_blossom_server(server: impl Into<String>) -> Action {
  let server = server.into();
  update(10063, move |event| {
    let factory = upsert(event, BlossomServerListFactory::create);
    send(factory.set_default_server(&server))
  })
}
