use super::{Event, EventStore, Filter, ObservableExt, Rx, tagged};
use crate::common::helpers::{ChannelMetadataContent, get_channel_metadata_content};
use indexmap::IndexMap;

fn moderation(
  store: &EventStore,
  channel: &Event,
  authors: &[String],
  kind: u64,
  tag_name: &'static str,
) -> Rx<IndexMap<String, String>> {
  let mut filter = tagged(&[kind], "e", &channel.id);
  filter.authors = Some(
    std::iter::once(&channel.pubkey)
      .chain(authors)
      .cloned()
      .collect(),
  );
  store
    .filters(&[filter], false)
    .scan(IndexMap::new(), move |mut reasons, event| {
      let content = serde_json::from_str::<serde_json::Value>(&event.content).unwrap_or_default();
      let reason = content["reason"].as_str().unwrap_or_default();
      for tag in event.tags {
        if let [name, value, ..] = &tag[..]
          && name == tag_name
          && !value.is_empty()
        {
          reasons.insert(value.clone(), reason.to_owned());
        }
      }
      reasons
    })
    .into_cloneable_boxed()
}

pub fn channel_hidden_model(
  store: &EventStore,
  channel: &Event,
  authors: &[String],
) -> Rx<IndexMap<String, String>> {
  moderation(store, channel, authors, 43, "e")
}

pub fn channel_muted_model(
  store: &EventStore,
  channel: &Event,
  authors: &[String],
) -> Rx<IndexMap<String, String>> {
  moderation(store, channel, authors, 44, "p")
}

pub fn channel_messages_model(store: &EventStore, channel: &Event) -> Rx<Vec<Event>> {
  store.timeline(&[tagged(&[42], "e", &channel.id)])
}

pub fn channel_metadata_model(
  store: &EventStore,
  channel: &Event,
) -> Rx<Option<ChannelMetadataContent>> {
  let mut changes = tagged(&[41], "e", &channel.id);
  changes.authors = Some(vec![channel.pubkey.clone()]);
  let creation = Filter {
    ids: Some(vec![channel.id.clone()]),
    ..Filter::default()
  };
  store
    .filters(&[creation, changes], false)
    .scan(channel.clone(), |current, event| {
      if current.pubkey == event.pubkey && event.created_at > current.created_at {
        event
      } else {
        current
      }
    })
    .map(|latest| get_channel_metadata_content(&latest))
    .into_cloneable_boxed()
}
