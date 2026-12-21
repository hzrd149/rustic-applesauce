use serde_json::Value;

use super::{Action, ActionError, edit::*};
use crate::{
  common::{
    factories::{
      Address, AppDataFactory, AppRecommendationFactory, NappletHandlerInput,
      NappletHandlersFactory, StatusLink, TrustedProvider, TrustedProviderListFactory,
      TrustedProviderSelector, UserStatusFactory, Values,
    },
    helpers::{get_app_data_encryption, parse_napplet_convention},
  },
  factory::{Emoji, to_event_template},
  helpers::has_hidden_tags,
};

pub fn update_app_data(identifier: impl Into<String>, data: Value) -> Action {
  let identifier = identifier.into();
  edit(
    Target::Current(30078, Some(identifier.clone())),
    Route::OutboxesAfterSigning,
    move |event| {
      send(match event {
        Some(existing) => AppDataFactory::typed(to_event_template(existing))
          .data(data.clone(), get_app_data_encryption(existing)),
        None => AppDataFactory::create(&identifier, data.clone(), None),
      })
    },
  )
}

pub fn recommend_app_handler(
  kind: u64,
  handler: impl Into<Address>,
  platform: Option<String>,
) -> Action {
  let handler = handler.into();
  edit(
    Target::Current(31989, Some(kind.to_string())),
    Route::Outboxes,
    move |event| {
      let factory = upsert(event, || AppRecommendationFactory::create(kind));
      send(factory.handler(handler.pointer()?, platform.clone()))
    },
  )
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum HandlerPlatform {
  #[default]
  All,
  Default,
  Named(String),
}

pub fn remove_app_handler_recommendation(
  kind: u64,
  handler: impl Into<Address>,
  platform: HandlerPlatform,
) -> Action {
  let handler = handler.into();
  edit(
    Target::Current(31989, Some(kind.to_string())),
    Route::Outboxes,
    move |event| {
      let Some(event) = event else { return Ok(None) };
      let factory = AppRecommendationFactory::typed(to_event_template(event));
      let address = handler.pointer()?;
      send(match &platform {
        HandlerPlatform::Default => factory.remove_default_handler(address),
        HandlerPlatform::Named(name) => factory.remove_handler(address, Some(name.clone())),
        HandlerPlatform::All => factory.remove_handler(address, None),
      })
    },
  )
}

#[derive(Clone, Debug, Default)]
pub struct SetUserStatusOptions {
  pub r#type: Option<String>,
  pub link: Option<StatusLink>,
  pub expiration: Option<u64>,
  pub emojis: Vec<Emoji>,
}

pub fn set_user_status(content: impl Into<String>, options: SetUserStatusOptions) -> Action {
  let content = content.into();
  edit(Target::New, Route::Outboxes, move |_| {
    let mut factory = UserStatusFactory::create(options.r#type.as_deref().unwrap_or("general"), "")
      .status(&content, options.emojis.clone());
    if let Some(link) = &options.link {
      factory = factory.link(link.clone());
    }
    if let Some(expiration) = options.expiration.filter(|n| *n > 0) {
      factory = factory.expiration(expiration);
    }
    send(factory)
  })
}

pub fn clear_user_status(status_type: Option<&str>) -> Action {
  let status_type = status_type.unwrap_or("general").to_owned();
  edit(Target::New, Route::Outboxes, move |_| {
    send(UserStatusFactory::create(&status_type, ""))
  })
}

fn trusted(
  change: impl Fn(TrustedProviderListFactory, bool) -> TrustedProviderListFactory
  + Send
  + Sync
  + 'static,
) -> Action {
  update(10040, move |event| {
    let factory = upsert(event, TrustedProviderListFactory::create);
    send(change(factory, event.is_some_and(has_hidden_tags)))
  })
}

pub fn add_trusted_provider(providers: impl Into<Values<TrustedProvider>>, hidden: bool) -> Action {
  let providers = providers.into();
  trusted(move |mut factory, _| {
    for provider in &providers.0 {
      factory = factory.add_provider(provider.clone(), hidden);
    }
    factory
  })
}

pub fn remove_trusted_provider(
  selectors: impl Into<Values<TrustedProviderSelector>>,
  hidden: bool,
) -> Action {
  let selectors = selectors.into();
  trusted(move |mut factory, _| {
    for selector in &selectors.0 {
      factory = factory.remove_provider(selector.clone(), hidden);
    }
    factory
  })
}

pub fn set_trusted_provider(provider: TrustedProvider, hidden: bool) -> Action {
  trusted(move |factory, has_hidden| {
    let mut factory = factory.set_provider(provider.clone(), hidden);
    if hidden || has_hidden {
      let slot = TrustedProviderSelector {
        kind: provider.kind,
        tag: provider.tag.clone(),
        service_pubkey: None,
      };
      factory = factory.remove_provider(slot, !hidden);
    }
    factory
  })
}

pub fn remove_trusted_service(service_pubkey: impl Into<String>) -> Action {
  let service_pubkey = service_pubkey.into();
  trusted(move |factory, has_hidden| {
    let mut factory = factory.remove_service(&service_pubkey, false);
    if has_hidden {
      factory = factory.remove_service(&service_pubkey, true);
    }
    factory
  })
}

pub fn move_trusted_provider(provider: TrustedProvider, hidden: bool) -> Action {
  let selector = TrustedProviderSelector {
    kind: provider.kind,
    tag: provider.tag.clone(),
    service_pubkey: Some(provider.service_pubkey.clone()),
  };
  trusted(move |factory, _| {
    factory
      .remove_provider(selector.clone(), !hidden)
      .add_provider(provider.clone(), hidden)
  })
}

fn handlers(
  archetype: String,
  change: impl Fn(NappletHandlersFactory, bool) -> NappletHandlersFactory + Send + Sync + 'static,
) -> Action {
  edit(
    Target::Current(31129, Some(archetype.clone())),
    Route::Outboxes,
    move |event| {
      let factory = match event {
        Some(current) => NappletHandlersFactory::modify(current)?,
        None => NappletHandlersFactory::create(&archetype),
      };
      send(change(factory, event.is_some_and(has_hidden_tags)))
    },
  )
}

pub fn add_napplet_handler(
  archetype: impl Into<String>,
  napplet: impl Into<NappletHandlerInput>,
  hidden: bool,
) -> Action {
  let napplet = napplet.into();
  handlers(archetype.into(), move |factory, _| {
    factory.handler(napplet.clone(), hidden)
  })
}

pub fn set_napplet_handler(
  archetype: impl Into<String>,
  napplet: impl Into<NappletHandlerInput>,
  hidden: bool,
) -> Action {
  let napplet = napplet.into();
  handlers(archetype.into(), move |factory, has_hidden| {
    let mut factory = factory.prefer_handler(napplet.clone(), hidden);
    if hidden || has_hidden {
      factory = factory.remove_handler(napplet.clone(), !hidden);
    }
    factory
  })
}

pub fn remove_napplet_handler(
  archetype: impl Into<String>,
  napplet: impl Into<NappletHandlerInput>,
) -> Action {
  let napplet = napplet.into();
  handlers(archetype.into(), move |factory, has_hidden| {
    let mut factory = factory.remove_handler(napplet.clone(), false);
    if has_hidden {
      factory = factory.remove_handler(napplet.clone(), true);
    }
    factory
  })
}

fn intent_handlers(
  identity: String,
  change: impl Fn(NappletHandlersFactory, &str, bool) -> NappletHandlersFactory + Send + Sync + 'static,
) -> Action {
  let Some(convention) = parse_napplet_convention(&identity) else {
    return Action::new(|_| async {
      Err(ActionError::Invalid("Invalid napplet convention identity"))
    });
  };
  handlers(convention.archetype, move |factory, has_hidden| {
    change(factory, &identity, has_hidden)
  })
}

pub fn add_napplet_intent_handler(
  identity: impl Into<String>,
  napplet: impl Into<NappletHandlerInput>,
  hidden: bool,
) -> Action {
  let napplet = napplet.into();
  intent_handlers(identity.into(), move |factory, identity, _| {
    factory.intent_handler(identity, napplet.clone(), hidden)
  })
}

pub fn set_napplet_intent_handler(
  identity: impl Into<String>,
  napplet: impl Into<NappletHandlerInput>,
  hidden: bool,
) -> Action {
  let napplet = napplet.into();
  intent_handlers(identity.into(), move |factory, identity, has_hidden| {
    let mut factory = factory.prefer_intent_handler(identity, napplet.clone(), hidden);
    if hidden || has_hidden {
      factory = factory.remove_intent_handler(identity, Some(napplet.clone()), !hidden);
    }
    factory
  })
}

pub fn remove_napplet_intent_handler(
  identity: impl Into<String>,
  napplet: Option<NappletHandlerInput>,
) -> Action {
  intent_handlers(identity.into(), move |factory, identity, has_hidden| {
    let mut factory = factory.remove_intent_handler(identity, napplet.clone(), false);
    if has_hidden {
      factory = factory.remove_intent_handler(identity, napplet.clone(), true);
    }
    factory
  })
}

pub fn clear_napplet_handlers(archetype: impl Into<String>) -> Action {
  edit(
    Target::Current(31129, Some(archetype.into())),
    Route::Outboxes,
    move |event| {
      let Some(event) = event else { return Ok(None) };
      send(NappletHandlersFactory::modify(event)?.clear())
    },
  )
}
