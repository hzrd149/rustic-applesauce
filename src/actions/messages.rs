use futures_util::{StreamExt, stream};
use indexmap::IndexSet;

use super::{Action, ActionContext, ActionError, edit::lookup};
use crate::{
  Event,
  casts::{User, cast_user},
  common::{
    factories::{
      CommentFactory, CommentParent, GiftWrapFactory, GiftWrapOptions, LegacyMessageFactory,
      ReportEventTarget, ReportFactory, RumorInput, Values, WrappedMessageFactory,
    },
    helpers::{CommentPointer, ReadListTags, get_conversation_participants, get_relays_from_list},
    operations::gift_wrap::to_rumor,
  },
  factory::{Emoji, MetaTagOptions, TextContentOptions},
  helpers::{get_inboxes, get_tag_value, relay_set, unix_now},
};

fn report(factory: ReportFactory) -> Action {
  Action::new(move |ctx| {
    let factory = factory.clone();
    async move {
      let signed = ctx.sign_factory(factory.created(unix_now())).await?;
      let relays = ctx.outboxes().await.filter(|list| !list.is_empty());
      ctx.publish_cached(signed, relays).await
    }
  })
}

pub fn report_user(pubkey: &str, reason: &str, comment: &str) -> Action {
  report(ReportFactory::create(pubkey, reason).content(comment))
}

pub fn report_event(event: impl Into<ReportEventTarget>, reason: &str, comment: &str) -> Action {
  report(ReportFactory::create(event.into(), reason).content(comment))
}

pub fn report_blob(
  hash: &str,
  event: impl Into<ReportEventTarget>,
  reason: &str,
  comment: &str,
  servers: Vec<String>,
) -> Action {
  let mut factory = ReportFactory::blob(hash, event, reason).content(comment);
  for server in servers {
    factory = factory.server(&server);
  }
  report(factory)
}

#[derive(Clone, Debug, Default)]
pub struct CommentFactoryOptions {
  pub text: TextContentOptions,
  pub meta: MetaTagOptions,
}

fn parent_author(parent: &CommentParent) -> Option<&str> {
  match parent {
    CommentParent::Full(event) => Some(&event.pubkey),
    CommentParent::Id(pointer) => pointer.author.as_deref(),
    CommentParent::Pointer(CommentPointer::Address(pointer)) => Some(&pointer.pubkey),
    CommentParent::Pointer(CommentPointer::Event(pointer)) => pointer.pubkey.as_deref(),
    CommentParent::Pointer(CommentPointer::External(_)) => None,
  }
}

async fn inboxes(user: &User) -> Option<Vec<String>> {
  lookup(user, 10002, None).await.as_ref().map(get_inboxes)
}

pub fn create_comment(
  parent: impl Into<CommentParent>,
  content: impl Into<String>,
  options: CommentFactoryOptions,
) -> Action {
  let (parent, content) = (parent.into(), content.into());
  Action::new(move |ctx| {
    let parent = parent.clone();
    let content = content.clone();
    let options = options.clone();
    async move {
      let author = parent_author(&parent)
        .map(|key| cast_user(key, &ctx.events))
        .transpose()?;
      let (author_inboxes, outboxes) = tokio::join!(
        async {
          match author {
            Some(author) => inboxes(&author).await,
            None => None,
          }
        },
        ctx.outboxes()
      );
      let draft = CommentFactory::create(parent, "")
        .text(content, options.text)
        .meta(options.meta);
      let signed = ctx.sign_factory(draft).await?;
      let relays = relay_set(author_inboxes.into_iter().chain(outboxes).flatten());
      ctx
        .publish_cached(signed, (!relays.is_empty()).then_some(relays))
        .await
    }
  })
}

#[derive(Clone, Debug, Default)]
pub struct LegacyMessageOptions {
  pub expiration: Option<u64>,
  pub emojis: Vec<Emoji>,
}

async fn message_relays(user: &User, skip_empty: bool) -> Option<Vec<String>> {
  let (dm, inboxes) = tokio::join!(lookup(user, 10050, None), inboxes(user));
  let usable = |relays: &Vec<String>| !skip_empty || !relays.is_empty();
  dm.map(|event| get_relays_from_list(&event, ReadListTags::Public))
    .filter(usable)
    .or_else(|| inboxes.filter(usable))
}

fn legacy_message(
  recipient: String,
  parent: Option<Event>,
  content: String,
  options: LegacyMessageOptions,
) -> Action {
  Action::new(move |ctx| {
    let recipient = recipient.clone();
    let parent = parent.clone();
    let content = content.clone();
    let options = options.clone();
    async move {
      let (key, mut draft) = match &parent {
        Some(parent) => {
          if parent.kind != 4 {
            return Err(ActionError::Invalid(
              "Legacy messages can only reply to other legacy messages",
            ));
          }
          let key = if parent.pubkey == ctx.pubkey {
            get_tag_value(parent, "p")
              .filter(|p| !p.is_empty())
              .ok_or(ActionError::Invalid("Could not determine reply recipient"))?
          } else {
            &parent.pubkey
          };
          (
            key,
            LegacyMessageFactory::reply(parent, key, &content, options.emojis),
          )
        }
        None => (
          recipient.as_str(),
          LegacyMessageFactory::create(&recipient, &content, options.emojis),
        ),
      };
      if let Some(expiration) = options.expiration.filter(|n| *n > 0) {
        draft = draft.expiration(expiration);
      }
      let receiver = cast_user(key, &ctx.events)?;
      let signed = ctx.sign_factory(draft).await?;
      let relays = message_relays(&receiver, false).await;
      ctx.publish_cached(signed, relays).await
    }
  })
}

pub fn send_legacy_message(
  recipient: &str,
  message: &str,
  options: LegacyMessageOptions,
) -> Action {
  legacy_message(recipient.into(), None, message.into(), options)
}

pub fn reply_to_legacy_message(
  parent: &Event,
  message: &str,
  options: LegacyMessageOptions,
) -> Action {
  legacy_message(String::new(), Some(parent.clone()), message.into(), options)
}

#[derive(Clone, Debug, Default)]
pub struct WrappedMessageOptions {
  pub emojis: Vec<Emoji>,
  pub gift_wrap: GiftWrapOptions,
}

async fn gift_wrap(
  ctx: &ActionContext,
  message: RumorInput,
  options: GiftWrapOptions,
) -> Result<(), ActionError> {
  let rumor = to_rumor(message, Some(&*ctx.signer)).await?;
  let inner = Event::from(rumor.clone());
  let mut participants: IndexSet<_> = get_conversation_participants(&inner)
    .map_err(|_| ActionError::Invalid("Expected a direct message rumor"))?
    .into_iter()
    .collect();
  participants.insert(ctx.pubkey.clone());

  let mut destinations = stream::iter(participants)
    .map(|recipient| async move {
      let relays = match cast_user(recipient.as_str(), &ctx.events) {
        Ok(user) => message_relays(&user, true).await,
        Err(_) => None,
      };
      (recipient, relays)
    })
    .buffered(16);
  let mut gifts = Vec::new();
  while let Some((recipient, relays)) = destinations.next().await {
    let gift =
      GiftWrapFactory::wrap_event(&*ctx.signer, &recipient, rumor.clone(), options.clone()).await?;
    gifts.push((gift, relays));
  }
  // Promise.allSettled in the upstream API attempts every recipient, even if
  // a relay rejects one of the publishes. A signing failure aborts before any.
  stream::iter(gifts)
    .for_each_concurrent(16, |(event, relays)| async move {
      let _ = ctx.publish_cached(event, relays).await;
    })
    .await;
  Ok(())
}

pub fn gift_wrap_message_to_participants(
  message: impl Into<RumorInput>,
  options: GiftWrapOptions,
) -> Action {
  let message = message.into();
  Action::new(move |ctx| {
    let message = message.clone();
    let options = options.clone();
    async move { gift_wrap(&ctx, message, options).await }
  })
}

fn wrapped_message(
  draft: WrappedMessageFactory,
  message: &str,
  options: WrappedMessageOptions,
) -> Action {
  let draft = draft.text(
    message,
    TextContentOptions {
      emojis: options.emojis,
      content_warning: None,
    },
  );
  Action::new(move |ctx| {
    let draft = draft.clone();
    let options = options.gift_wrap.clone();
    async move {
      let stamped = draft
        .created(unix_now())
        .stamp_with(ctx.signer.clone())
        .await?;
      if stamped.pubkey != ctx.pubkey {
        return Err(ActionError::AccountChanged);
      }
      ctx
        .run(gift_wrap_message_to_participants(stamped, options))
        .await
    }
  })
}

pub fn send_wrapped_message(
  participants: impl Into<Values>,
  message: &str,
  options: WrappedMessageOptions,
) -> Action {
  wrapped_message(
    WrappedMessageFactory::create(participants, message),
    message,
    options,
  )
}

pub fn reply_to_wrapped_message(
  parent: impl Into<Event>,
  message: &str,
  options: WrappedMessageOptions,
) -> Action {
  let parent = parent.into();
  let recipient = get_tag_value(&parent, "p").unwrap_or(&parent.pubkey);
  wrapped_message(
    WrappedMessageFactory::reply(&parent, recipient, message),
    message,
    options,
  )
}
