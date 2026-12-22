use super::{ListEvent, NSITE_KIND, first, named, part};
use crate::{
  Event, Filter,
  helpers::{
    AddressPointer, CachedEvent, ContentError, EncryptionMethod, EventPointer, ProfilePointer,
    get_address_pointer_from_a_tag, get_cached_value, get_display_name, get_hidden_content,
    get_profile_content, get_profile_picture, get_replaceable_identifier,
    is_hidden_content_unlocked, is_nip04_encrypted, is_valid_profile, lock_hidden_content,
    naddr_encode, nevent_encode, note_encode, nprofile_encode, npub_encode, safe_parse,
    set_cached_value, unlock_hidden_content_with_method,
  },
  signers::Signer,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const APP_DATA_KIND: u64 = 30078;
pub const APP_DATA_CONTENT_SYMBOL: &str = "app-data-content";
pub const APP_HANDLER_KIND: u64 = 31990;
pub const APP_RECOMMENDATION_KIND: u64 = 31989;

pub fn has_app_data(event: &Event) -> bool {
  event.kind == APP_DATA_KIND && !event.content.is_empty()
}
pub fn get_app_data_encryption(event: &Event) -> Option<EncryptionMethod> {
  if event.content.is_empty() || safe_parse::<Value>(&event.content).is_some() {
    return None;
  }
  if is_nip04_encrypted(&event.content) {
    Some(EncryptionMethod::Nip04)
  } else {
    Some(EncryptionMethod::Nip44)
  }
}
pub fn is_app_data_unlocked(event: &CachedEvent) -> bool {
  is_hidden_content_unlocked(event)
}
pub fn get_app_data_content(event: &impl ListEvent) -> Option<Value> {
  let cached = event.cached_event();
  if let Some(data) = cached.and_then(|e| get_cached_value::<Value>(e, APP_DATA_CONTENT_SYMBOL)) {
    return Some(data.clone());
  }
  let content = &event.as_event().content;
  if content.is_empty() {
    return None;
  }
  safe_parse(content).or_else(|| cached.and_then(get_hidden_content).and_then(safe_parse))
}

#[derive(thiserror::Error, Debug)]
pub enum AppDataError {
  #[error(transparent)]
  Content(#[from] ContentError),
  #[error("Failed to parse decrypted application data as JSON")]
  Malformed,
}
pub async fn unlock_app_data(
  event: &mut CachedEvent,
  signer: &dyn Signer,
) -> Result<Option<Value>, AppDataError> {
  unlock_app_data_with_method(event, signer, None).await
}
pub async fn unlock_app_data_with_method(
  event: &mut CachedEvent,
  signer: &dyn Signer,
  method: Option<EncryptionMethod>,
) -> Result<Option<Value>, AppDataError> {
  let data = if let Some(detected) = get_app_data_encryption(event) {
    let plaintext =
      unlock_hidden_content_with_method(event, signer, Some(method.unwrap_or(detected))).await?;
    Some(safe_parse(plaintext).ok_or(AppDataError::Malformed)?)
  } else {
    get_app_data_content(event)
  };
  if let Some(value) = &data {
    set_cached_value(event, APP_DATA_CONTENT_SYMBOL, value.clone());
  }
  Ok(data)
}
pub fn lock_app_data(event: &mut CachedEvent) {
  crate::helpers::delete_cached_value(event, APP_DATA_CONTENT_SYMBOL);
  lock_hidden_content(event);
}

pub type HandlerLinkPlatform = String;
pub type HandlerLinkType = String;
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HandlerLink {
  pub url: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub r#type: Option<HandlerLinkType>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ClientTag {
  pub name: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub pointer: Option<AddressPointer>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RecommendedHandler {
  pub pointer: AddressPointer,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub platform: Option<HandlerLinkPlatform>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HandlerPointer {
  Event(EventPointer),
  Address(AddressPointer),
  Profile(ProfilePointer),
}
impl From<EventPointer> for HandlerPointer {
  fn from(pointer: EventPointer) -> Self {
    Self::Event(pointer)
  }
}
impl From<&EventPointer> for HandlerPointer {
  fn from(pointer: &EventPointer) -> Self {
    Self::Event(pointer.clone())
  }
}
impl From<AddressPointer> for HandlerPointer {
  fn from(pointer: AddressPointer) -> Self {
    Self::Address(pointer)
  }
}
impl From<&AddressPointer> for HandlerPointer {
  fn from(pointer: &AddressPointer) -> Self {
    Self::Address(pointer.clone())
  }
}
impl From<ProfilePointer> for HandlerPointer {
  fn from(pointer: ProfilePointer) -> Self {
    Self::Profile(pointer)
  }
}
impl From<&ProfilePointer> for HandlerPointer {
  fn from(pointer: &ProfilePointer) -> Self {
    Self::Profile(pointer.clone())
  }
}

pub fn is_valid_app_handler(event: &Event) -> bool {
  event.kind == APP_HANDLER_KIND && !get_handler_identifier(event).is_empty()
}
pub fn get_handler_identifier(event: &Event) -> &str {
  get_replaceable_identifier(event)
}
fn nsite_tag(event: &Event, name: &str) -> Option<AddressPointer> {
  get_address_pointer_from_a_tag(first(&event.tags, name)?).filter(|p| p.kind == NSITE_KIND)
}
pub fn get_handler_latest_pointer(event: &Event) -> Option<AddressPointer> {
  nsite_tag(event, "latest")
}
pub fn get_handler_next_pointer(event: &Event) -> Option<AddressPointer> {
  nsite_tag(event, "next")
}
pub fn get_app_handlers_filter(kind: u64) -> Filter {
  Filter {
    kinds: Some(vec![APP_HANDLER_KIND]),
    tags: [("#k".into(), vec![kind.to_string()])].into(),
    ..Default::default()
  }
}
pub trait HandlerTags {
  fn handler_tags(&self) -> &[Vec<String>];
}
impl HandlerTags for Event {
  fn handler_tags(&self) -> &[Vec<String>] {
    &self.tags
  }
}
impl HandlerTags for crate::factory::EventTemplate {
  fn handler_tags(&self) -> &[Vec<String>] {
    &self.tags
  }
}
pub fn get_handler_links(event: &impl HandlerTags, platform: &str) -> Vec<HandlerLink> {
  named(event.handler_tags(), platform)
    .filter_map(|t| {
      Some(HandlerLink {
        url: part(t, 1)?.to_owned(),
        r#type: part(t, 2).map(str::to_owned),
      })
    })
    .collect()
}
pub fn get_handler_platforms(event: &impl HandlerTags) -> Vec<String> {
  ["web", "ios", "android"]
    .into_iter()
    .filter(|platform| named(event.handler_tags(), platform).any(|t| part(t, 1).is_some()))
    .map(str::to_owned)
    .collect()
}
pub fn get_client_tag(event: &Event) -> Option<ClientTag> {
  let tag = named(&event.tags, "client").find(|t| part(t, 1).is_some())?;
  Some(ClientTag {
    name: tag[1].clone(),
    pointer: get_address_pointer_from_a_tag(&tag[1..]).filter(|p| p.kind == APP_HANDLER_KIND),
  })
}
fn digits(input: &str) -> bool {
  !input.is_empty() && input.bytes().all(|c| c.is_ascii_digit())
}
pub fn get_handler_supported_kinds(event: &Event) -> Vec<u64> {
  named(&event.tags, "k")
    .filter_map(|tag| part(tag, 1).filter(|s| digits(s))?.parse().ok())
    .collect()
}
pub fn get_handler_name(event: &Event) -> String {
  get_display_name(event, None).unwrap_or_default()
}
pub fn get_handler_picture(event: &Event, fallback: Option<&str>) -> Option<String> {
  if is_valid_profile(event) {
    get_profile_picture(event, fallback)
  } else {
    fallback.map(str::to_owned)
  }
}
pub fn get_handler_description(event: &Event) -> Option<String> {
  if !matches!(event.kind, 0 | APP_HANDLER_KIND) {
    return None;
  }
  get_profile_content(event)?
    .get("about")?
    .as_str()
    .map(str::to_owned)
}

pub fn get_handler_link_template<'a>(
  event: &'a impl HandlerTags,
  platform: &str,
  link_type: Option<&str>,
) -> Option<&'a str> {
  let kind = link_type.filter(|s| !s.is_empty());
  event
    .handler_tags()
    .iter()
    .find(|t| part(t, 0) == Some(platform) && part(t, 2) == kind)?
    .get(1)
    .map(String::as_str)
}
fn link(
  event: &impl HandlerTags,
  platform: &str,
  kind: Option<&str>,
  encode: impl FnOnce() -> Option<String>,
) -> Option<String> {
  let template = get_handler_link_template(event, platform, kind)?;
  if template.is_empty() {
    return None;
  }
  Some(template.replacen("<bech32>", &encode()?, 1))
}
pub fn create_handler_profile_link(
  event: &impl HandlerTags,
  pointer: &ProfilePointer,
  platform: &str,
) -> Option<String> {
  link(event, platform, Some("nprofile"), || {
    nprofile_encode(pointer)
  })
  .or_else(|| {
    link(event, platform, Some("npub"), || {
      npub_encode(&pointer.pubkey)
    })
  })
  .or_else(|| link(event, platform, None, || nprofile_encode(pointer)))
}
pub fn create_handler_event_link(
  event: &impl HandlerTags,
  pointer: &EventPointer,
  platform: &str,
) -> Option<String> {
  link(event, platform, Some("nevent"), || nevent_encode(pointer))
    .or_else(|| link(event, platform, Some("note"), || note_encode(&pointer.id)))
    .or_else(|| link(event, platform, None, || nevent_encode(pointer)))
}
pub fn create_handler_address_link(
  event: &impl HandlerTags,
  pointer: &AddressPointer,
  platform: &str,
) -> Option<String> {
  link(event, platform, Some("naddr"), || naddr_encode(pointer))
    .or_else(|| link(event, platform, None, || naddr_encode(pointer)))
}
pub fn create_handler_link(
  event: &impl HandlerTags,
  pointer: impl Into<HandlerPointer>,
  platform: &str,
  web_fallback: bool,
) -> Option<String> {
  let pointer = pointer.into();
  let resolve = |platform: &str| match &pointer {
    HandlerPointer::Event(p) => create_handler_event_link(event, p, platform),
    HandlerPointer::Address(p) => create_handler_address_link(event, p, platform),
    HandlerPointer::Profile(p) => create_handler_profile_link(event, p, platform),
  };
  resolve(platform).or_else(|| {
    if web_fallback && platform != "web" {
      resolve("web")
    } else {
      None
    }
  })
}

pub fn get_app_recommendations_filter(kind: u64, authors: Option<Vec<String>>) -> Filter {
  Filter {
    kinds: Some(vec![APP_RECOMMENDATION_KIND]),
    authors,
    tags: [("#d".into(), vec![kind.to_string()])].into(),
    ..Default::default()
  }
}
pub fn is_valid_app_recommendation(event: &Event) -> bool {
  event.kind == APP_RECOMMENDATION_KIND && digits(get_replaceable_identifier(event))
}
pub fn get_recommendation_kind(event: &Event) -> Option<u64> {
  if !is_valid_app_recommendation(event) {
    return None;
  }
  get_replaceable_identifier(event).parse().ok()
}
pub fn get_recommended_handlers(event: &Event) -> Vec<RecommendedHandler> {
  named(&event.tags, "a")
    .filter_map(|t| {
      let pointer = get_address_pointer_from_a_tag(t).filter(|p| p.kind == APP_HANDLER_KIND)?;
      Some(RecommendedHandler {
        pointer,
        platform: part(t, 3).map(str::to_owned),
      })
    })
    .collect()
}
impl CachedEvent {
  pub fn get_app_data_content(&mut self) -> Option<&Value> {
    if get_cached_value::<Value>(self, APP_DATA_CONTENT_SYMBOL).is_none() {
      let data = get_app_data_content(self)?;
      set_cached_value(self, APP_DATA_CONTENT_SYMBOL, data);
    }
    get_cached_value(self, APP_DATA_CONTENT_SYMBOL)
  }
}

#[cfg(test)]
mod tests {
  use super::super::event;
  use super::*;
  use crate::{
    factory::EventTemplate, helpers::set_hidden_content_cache, signers::PrivateKeySigner,
  };
  use serde_json::json;

  #[tokio::test]
  async fn app_data_unlock_supports_both_nips_and_relocking_clears_derived_content() {
    let signer = PrivateKeySigner::new();
    let data = json!({"foo":"bar"});
    for (method, ciphertext) in [
      (
        EncryptionMethod::Nip04,
        signer
          .nip04_encrypt(&signer.public_key(), &data.to_string())
          .await
          .unwrap(),
      ),
      (
        EncryptionMethod::Nip44,
        signer
          .nip44_encrypt(&signer.public_key(), &data.to_string())
          .await
          .unwrap(),
      ),
    ] {
      let mut app = event(APP_DATA_KIND, &[&["d", "preferences"]]);
      assert_eq!(APP_DATA_KIND, 30078);
      assert!(!has_app_data(&app));
      app.pubkey = signer.public_key();
      app.content = ciphertext;
      assert!(has_app_data(&app));
      assert_eq!(get_app_data_encryption(&app), Some(method));
      let mut app = CachedEvent::new(app);
      assert!(!is_app_data_unlocked(&app));
      assert!(get_app_data_content(&app).is_none());
      let unlocked = unlock_app_data(&mut app, &signer).await.unwrap();
      assert_eq!(unlocked.as_ref(), Some(&data));
      assert!(is_app_data_unlocked(&app));
      assert_eq!(get_app_data_content(&app).as_ref(), Some(&data));
      assert_eq!(
        get_cached_value::<Value>(&app, APP_DATA_CONTENT_SYMBOL),
        Some(&data)
      );
      assert!(get_app_data_content(&app.clone().into_event()).is_none());
      assert_eq!(
        serde_json::to_value(&app)
          .unwrap()
          .get(APP_DATA_CONTENT_SYMBOL),
        None
      );
      lock_app_data(&mut app);
      assert!(!app.cache().contains(APP_DATA_CONTENT_SYMBOL));
      assert_eq!(get_app_data_content(&app), None);
      set_hidden_content_cache(&mut app, data.to_string()).unwrap();
      assert_eq!(app.get_app_data_content(), Some(&data));
      set_hidden_content_cache(&mut app, "invalid".into()).unwrap();
      assert_eq!(
        unlock_app_data(&mut app, &signer)
          .await
          .unwrap_err()
          .to_string(),
        "Failed to parse decrypted application data as JSON"
      );
    }
  }

  #[tokio::test]
  async fn app_data_preserves_false_zero_null_and_empty_json_without_caching_malformed_input() {
    let signer = PrivateKeySigner::new();
    let mut plain = event(APP_DATA_KIND, &[]);
    let mut empty = CachedEvent::new(plain.clone());
    assert_eq!(unlock_app_data(&mut empty, &signer).await.unwrap(), None);
    for value in [json!(false), json!(0), Value::Null, json!("")] {
      plain.content = value.to_string();
      assert_eq!(get_app_data_encryption(&plain), None);
      assert_eq!(get_app_data_content(&plain).as_ref(), Some(&value));
      let mut cached = CachedEvent::new(plain.clone());
      assert_eq!(cached.get_app_data_content(), Some(&value));
      assert_eq!(cached.get_app_data_content(), Some(&value));
      assert_eq!(
        get_cached_value::<Value>(&cached, APP_DATA_CONTENT_SYMBOL),
        Some(&value)
      );
      assert_eq!(
        unlock_app_data_with_method(&mut cached, &signer, None)
          .await
          .unwrap(),
        Some(value)
      );
    }
    plain.content = "not-json".into();
    let mut invalid = CachedEvent::new(plain);
    assert!(invalid.get_app_data_content().is_none());
    assert!(!invalid.cache().contains(APP_DATA_CONTENT_SYMBOL));
  }

  fn handler() -> Event {
    let mut handler = event(
      APP_HANDLER_KIND,
      &[
        &["d", "app-handler"],
        &["k", "0"],
        &["k", "1"],
        &["k", "30023"],
        &["k", "1a"],
        &["k", "+33"],
        &["k"],
        &["web", "https://example.com/npub/<bech32>", "npub"],
        &["web", "https://example.com/profile/<bech32>", "nprofile"],
        &["web", "https://example.com/note/<bech32>", "note"],
        &["web", "https://example.com/event/<bech32>", "nevent"],
        &["web", "https://example.com/article/<bech32>", "naddr"],
        &["ios", "testhandler://<bech32>"],
        &["android", "testhandler://<bech32>"],
      ],
    );
    handler.content=json!({"name":"Test Handler","display_name":"Test Handler App","picture":"https://example.com/logo.png","about":"Read notes"}).to_string();
    handler
  }

  #[test]
  fn handler_metadata_reuses_profile_fields_and_filters_supported_kinds() {
    let mut app = handler();
    assert_eq!(APP_HANDLER_KIND, 31990);
    assert!(is_valid_app_handler(&app));
    assert_eq!(get_handler_identifier(&app), "app-handler");
    assert_eq!(get_handler_supported_kinds(&app), [0, 1, 30023]);
    assert_eq!(get_handler_name(&app), "Test Handler App");
    assert_eq!(
      get_handler_picture(&app, None).as_deref(),
      Some("https://example.com/logo.png")
    );
    assert_eq!(get_handler_description(&app).as_deref(), Some("Read notes"));
    assert_eq!(get_handler_platforms(&app), ["web", "ios", "android"]);
    assert_eq!(get_handler_links(&app, "web").len(), 5);
    assert_eq!(
      get_handler_links(&app, "ios"),
      [HandlerLink {
        url: "testhandler://<bech32>".into(),
        r#type: None
      }]
    );
    assert_eq!(
      get_handler_link_template(&app, "ios", None),
      Some("testhandler://<bech32>")
    );
    assert_eq!(
      get_handler_link_template(&app, "web", Some("nprofile")),
      Some("https://example.com/profile/<bech32>")
    );
    assert!(get_handler_link_template(&app, "web", Some("nsec")).is_none());
    assert_eq!(
      serde_json::to_value(get_app_handlers_filter(30023)).unwrap(),
      json!({"kinds":[31990],"#k":["30023"]})
    );
    app.tags.clear();
    app.content.clear();
    assert_eq!(
      get_handler_picture(&app, Some("fallback")).as_deref(),
      Some("fallback")
    );
    assert_eq!(get_handler_description(&app), None);
    assert!(get_handler_supported_kinds(&app).is_empty());
    assert!(!is_valid_app_handler(&app));
    assert!(!is_valid_app_handler(&event(1, &[&["d", "app"]])));
  }

  #[test]
  fn handler_links_prefer_typed_templates_then_basic_and_platform_fallbacks() {
    let mut app = handler();
    let profile = ProfilePointer::from(app.pubkey.clone());
    let note = EventPointer {
      id: app.id.clone(),
      ..Default::default()
    };
    let article = AddressPointer {
      kind: 30023,
      pubkey: app.pubkey.clone(),
      identifier: "article".into(),
      ..Default::default()
    };
    let profile_link = format!(
      "https://example.com/profile/{}",
      nprofile_encode(&profile).unwrap()
    );
    let note_link = format!(
      "https://example.com/event/{}",
      nevent_encode(&note).unwrap()
    );
    let article_link = format!(
      "https://example.com/article/{}",
      naddr_encode(&article).unwrap()
    );
    assert_eq!(
      create_handler_profile_link(&app, &profile, "web"),
      Some(profile_link.clone())
    );
    assert_eq!(
      create_handler_event_link(&app, &note, "web"),
      Some(note_link.clone())
    );
    assert_eq!(
      create_handler_address_link(&app, &article, "web"),
      Some(article_link.clone())
    );
    assert_eq!(
      create_handler_link(&app, &profile, "web", true),
      Some(profile_link.clone())
    );
    assert_eq!(
      create_handler_link(&app, &note, "web", true),
      Some(note_link.clone())
    );
    assert_eq!(
      create_handler_link(&app, &article, "web", true),
      Some(article_link.clone())
    );
    assert_eq!(
      create_handler_link(&app, article.clone(), "missing", false),
      None
    );
    assert_eq!(
      create_handler_link(&app, article.clone(), "missing", true),
      Some(article_link)
    );
    assert_eq!(
      create_handler_link(&app, profile.clone(), "missing", true),
      Some(profile_link)
    );
    assert_eq!(
      create_handler_link(&app, note.clone(), "missing", true),
      Some(note_link)
    );
    for (pointer, encoded) in [
      (HandlerPointer::from(&profile), nprofile_encode(&profile)),
      (HandlerPointer::from(&note), nevent_encode(&note)),
      (HandlerPointer::from(&article), naddr_encode(&article)),
    ] {
      assert_eq!(
        create_handler_link(&app, pointer, "ios", true),
        Some(format!("testhandler://{}", encoded.unwrap()))
      );
    }
    app
      .tags
      .retain(|t| !matches!(part(t, 2), Some("nprofile" | "nevent" | "naddr")));
    assert_eq!(create_handler_link(&app, &article, "web", true), None);
    assert_eq!(
      create_handler_event_link(&app, &note, "web"),
      Some(format!(
        "https://example.com/note/{}",
        note_encode(&note.id).unwrap()
      ))
    );
    assert_eq!(
      create_handler_profile_link(&app, &profile, "web"),
      Some(format!(
        "https://example.com/npub/{}",
        npub_encode(&profile.pubkey).unwrap()
      ))
    );
    let draft = EventTemplate {
      kind: APP_HANDLER_KIND,
      created_at: 0,
      tags: vec![vec!["web".into(), "https://app.com/<bech32>".into()]],
      content: String::new(),
    };
    assert_eq!(
      create_handler_link(&draft, &profile, "web", true),
      Some(format!(
        "https://app.com/{}",
        nprofile_encode(&profile).unwrap()
      ))
    );
    assert_eq!(
      create_handler_link(&event(1, &[&["web", ""]]), &profile, "web", true),
      None
    );
  }

  #[test]
  fn handler_hints_and_recommendations_accept_only_their_expected_address_kinds() {
    let key = "b".repeat(64);
    let app = event(
      APP_HANDLER_KIND,
      &[
        &["d", "app"],
        &[
          "latest",
          &format!("35128:{key}:app"),
          "wss://relay.example.com",
        ],
        &["next", &format!("15128:{key}:")],
      ],
    );
    let latest = get_handler_latest_pointer(&app).unwrap();
    assert_eq!(latest.kind, 35128);
    assert_eq!(latest.identifier, "app");
    assert_eq!(latest.relays, ["wss://relay.example.com/"]);
    assert!(get_handler_next_pointer(&app).is_none());
    let client = event(
      1,
      &[&[
        "client",
        "My Client",
        &format!("31990:{key}:app"),
        "wss://relay.example.com",
      ]],
    );
    let tag = get_client_tag(&client).unwrap();
    assert_eq!(tag.name, "My Client");
    assert_eq!(tag.pointer.unwrap().kind, APP_HANDLER_KIND);
    assert!(
      get_client_tag(&event(1, &[&["client", "Bare"]]))
        .unwrap()
        .pointer
        .is_none()
    );
    assert!(get_client_tag(&app).is_none());
    let mut rec = event(
      APP_RECOMMENDATION_KIND,
      &[
        &["d", "31337"],
        &[
          "a",
          &format!("31990:{key}:web-app"),
          "wss://relay.example.com",
          "web",
        ],
        &["a", &format!("31990:{key}:bare")],
        &["a", &format!("30023:{key}:article")],
      ],
    );
    assert_eq!(APP_RECOMMENDATION_KIND, 31989);
    assert!(is_valid_app_recommendation(&rec));
    assert_eq!(get_recommendation_kind(&rec), Some(31337));
    let handlers = get_recommended_handlers(&rec);
    assert_eq!(handlers.len(), 2);
    assert_eq!(handlers[0].pointer.relays, ["wss://relay.example.com/"]);
    assert_eq!(handlers[0].platform.as_deref(), Some("web"));
    assert_eq!(handlers[1].pointer.identifier, "bare");
    assert!(handlers[1].platform.is_none());
    rec.tags[0][1] = "notes".into();
    assert!(!is_valid_app_recommendation(&rec));
    assert_eq!(get_recommendation_kind(&rec), None);
    assert_eq!(
      serde_json::to_value(get_app_recommendations_filter(1, Some(vec![key.clone()]))).unwrap(),
      json!({"kinds":[31989],"#d":["1"],"authors":[key]})
    );
  }

  #[tokio::test]
  async fn incomplete_handlers_and_undecryptable_app_data_produce_no_cached_projection() {
    let signer = PrivateKeySigner::new();
    let mut invalid = CachedEvent::new(Event {
      content: "invalid".into(),
      ..event(APP_DATA_KIND, &[])
    });
    assert!(unlock_app_data(&mut invalid, &signer).await.is_err());
    assert_eq!(get_app_data_content(&invalid), None);
    assert!(!invalid.cache().contains(APP_DATA_CONTENT_SYMBOL));
    let mut handler = event(
      APP_HANDLER_KIND,
      &[&["web"], &["ios", "https://app.test/<bech32>", "nprofile"]],
    );
    assert!(get_handler_links(&handler, "web").is_empty());
    assert_eq!(get_handler_latest_pointer(&handler), None);
    assert_eq!(get_handler_description(&handler), None);
    handler.content = "{}".into();
    assert_eq!(get_handler_description(&handler), None);
    assert_eq!(get_handler_description(&event(1, &[])), None);
    assert_eq!(
      create_handler_profile_link(&handler, &ProfilePointer::from("invalid"), "ios"),
      None
    );
    handler.tags[1][1].clear();
    assert_eq!(
      create_handler_profile_link(&handler, &ProfilePointer::from("a".repeat(64)), "ios"),
      None
    );
  }
}
