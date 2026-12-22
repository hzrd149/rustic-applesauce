use std::sync::Arc;

use futures_util::future::BoxFuture;

use super::{
  ContentWarning, Emoji, EventFactory, FactoryError, Tags, TextContentOptions, operations::tag,
};
use crate::{
  helpers::{AddressPointer, EventPointer, ProfilePointer},
  signers::Signer,
};

pub type Operation<I, R> =
  Arc<dyn Fn(I) -> BoxFuture<'static, Result<R, FactoryError>> + Send + Sync>;

#[derive(Clone, Default)]
pub struct RelayHintContext {
  pub get_event_relay_hint: Option<Operation<String, Option<String>>>,
  pub get_pubkey_relay_hint: Option<Operation<String, Option<String>>>,
}

async fn hint(
  resolver: &Option<Operation<String, Option<String>>>,
  key: &str,
) -> Result<Option<String>, FactoryError> {
  match resolver {
    Some(resolve) => resolve(key.to_owned()).await,
    None => Ok(None),
  }
}

impl RelayHintContext {
  pub fn profile_pointer(
    &self,
    pointer: impl Into<ProfilePointer>,
    replace: bool,
  ) -> Operation<Tags, Tags> {
    let pointer = pointer.into();
    let resolver = self.get_pubkey_relay_hint.clone();
    Arc::new(move |mut tags| {
      let (pointer, resolver) = (pointer.clone(), resolver.clone());
      Box::pin(async move {
        tag::add_profile_pointer_tag_with(
          &mut tags,
          &pointer,
          async |key| hint(&resolver, key).await,
          replace,
        )
        .await?;
        Ok(tags)
      })
    })
  }

  pub fn event_pointer(
    &self,
    pointer: impl Into<EventPointer>,
    replace: bool,
  ) -> Operation<Tags, Tags> {
    let pointer = pointer.into();
    let resolver = self.get_event_relay_hint.clone();
    Arc::new(move |mut tags| {
      let (pointer, resolver) = (pointer.clone(), resolver.clone());
      Box::pin(async move {
        tag::add_event_pointer_tag_with(
          &mut tags,
          &pointer,
          async |key| hint(&resolver, key).await,
          replace,
        )
        .await?;
        Ok(tags)
      })
    })
  }

  pub fn address_pointer(&self, pointer: AddressPointer, replace: bool) -> Operation<Tags, Tags> {
    let resolver = self.get_pubkey_relay_hint.clone();
    Arc::new(move |mut tags| {
      let (pointer, resolver) = (pointer.clone(), resolver.clone());
      Box::pin(async move {
        tag::add_address_pointer_tag_with(
          &mut tags,
          &pointer,
          async |key| hint(&resolver, key).await,
          replace,
        )
        .await?;
        Ok(tags)
      })
    })
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientAddress {
  pub pubkey: String,
  pub identifier: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventFactoryClient {
  pub name: String,
  pub address: Option<ClientAddress>,
}

#[derive(Clone, Default)]
pub struct EventFactoryServices {
  pub signer: Option<Arc<dyn Signer>>,
  pub relay_hints: RelayHintContext,
  pub emojis: Vec<Emoji>,
  pub client: Option<EventFactoryClient>,
}

impl EventFactoryServices {
  pub async fn get_event_relay_hint(&self, id: &str) -> Result<Option<String>, FactoryError> {
    hint(&self.relay_hints.get_event_relay_hint, id).await
  }

  pub async fn get_pubkey_relay_hint(&self, pubkey: &str) -> Result<Option<String>, FactoryError> {
    hint(&self.relay_hints.get_pubkey_relay_hint, pubkey).await
  }

  pub fn configure<K>(&self, mut factory: EventFactory<K>) -> EventFactory<K> {
    if let Some(signer) = &self.signer {
      factory = factory.with_signer(signer.clone());
    }
    if let Some(client) = &self.client {
      let pointer = client.address.as_ref().map(|address| AddressPointer {
        kind: 31990,
        pubkey: address.pubkey.clone(),
        identifier: address.identifier.clone(),
        relays: vec![],
      });
      factory = factory.client_tag(&client.name, pointer);
    }
    factory
  }

  pub fn text_options(&self, content_warning: Option<ContentWarning>) -> TextContentOptions {
    TextContentOptions {
      emojis: self.emojis.clone(),
      content_warning,
    }
  }
}
