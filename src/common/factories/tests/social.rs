use super::*;
use op::{reaction, share};

fn article() -> Event {
  let mut event = event(30023);
  event.tags = tags![["d", "blog"]];
  event
}
fn splits() -> ZapOptions {
  ZapOptions {
    splits: Some(vec![ZapSplit {
      pubkey: "author".into(),
      weight: 1,
      relay: None,
    }]),
  }
}

#[tokio::test]
async fn highlights_bind_source_pointers_and_attribution_roles() {
  let event = article();
  let attrs = |person: &str, role: &str| HighlightAttribution {
    pubkey: person.into(),
    relays: vec![],
    role: role.into(),
  };
  let draft = HighlightFactory::create("source text", &event)
    .add_attribution(attrs("one", "author"))
    .attributions(vec![attrs("two", ""), attrs("three", "editor")])
    .context("context")
    .comment("note")
    .zap_split(splits())
    .await
    .unwrap();
  assert_eq!(draft.kind, 9802);
  assert_eq!(draft.content, "source text");
  assert_eq!(
    draft.tags,
    tags![
      ["e", event.id],
      ["a", format!("30023:{}:blog", event.pubkey)],
      ["p", "one", "", "author"],
      ["p", "two", "", "mention"],
      ["p", "three", "", "editor"],
      ["context", "context"],
      ["comment", "note"],
      ["zap", "author", "", 1]
    ]
  );
  let refed = HighlightFactory::create("one", "url")
    .source(String::from("new"))
    .source(address(30023, "blog"))
    .source(EventPointer::from(event.id.clone()))
    .await
    .unwrap();
  assert_eq!(
    refed.tags,
    tags![
      ["r", "new"],
      ["a", format!("30023:{}:blog", event.pubkey)],
      ["e", event.id]
    ]
  );
}

#[tokio::test]
async fn reactions_bind_notes_rumors_or_minimal_targets_and_include_custom_emoji() {
  let note = event(1);
  let like = ReactionFactory::like(&note).await.unwrap();
  assert_eq!(like.kind, 7);
  assert_eq!(like.content, "+");
  assert_eq!(
    like.tags,
    tags![["e", note.id], ["p", note.pubkey], ["k", 1]]
  );
  assert_eq!(ReactionFactory::dislike(&note).await.unwrap().content, "-");
  let article = article();
  let rumor = Rumor {
    id: article.id.clone(),
    pubkey: article.pubkey.clone(),
    template: to_event_template(&article),
  };
  let reaction = ReactionFactory::create(&rumor, emoji()).await.unwrap();
  assert_eq!(reaction.content, ":apple:");
  assert_eq!(
    reaction.tags,
    tags![
      ["e", article.id],
      ["p", article.pubkey],
      ["a", format!("30023:{}:blog", article.pubkey)],
      ["k", 30023],
      ["emoji", "apple", "https://cdn/a.png"]
    ]
  );
  let mut draft = blank_event_template(7);
  reaction::set_reaction_parent(
    &mut draft,
    &(&article).into(),
    Some("event"),
    Some("author"),
  );
  assert_eq!(
    draft.tags,
    tags![
      ["e", article.id, "event"],
      ["p", article.pubkey, "author"],
      ["a", format!("30023:{}:blog", article.pubkey), "event"],
      ["k", 30023]
    ]
  );
  let minimal = ReactionParent {
    id: article.id.clone(),
    pubkey: article.pubkey.clone(),
    kind: article.kind,
    identifier: None,
  };
  let text = ReactionFactory::create(minimal, "⭐".to_owned())
    .await
    .unwrap();
  assert_eq!(text.content, "⭐");
  assert_eq!(text.tags.len(), 3);
}

#[tokio::test]
async fn reposts_choose_generic_kind_and_embed_the_signed_source() {
  let signed = NoteFactory::create("a note")
    .sign_with(Arc::new(PrivateKeySigner::new()))
    .await
    .unwrap();
  let simple = ShareFactory::share(&signed).await.unwrap();
  assert_eq!(simple.kind, 6);
  assert_eq!(
    serde_json::from_str::<Event>(&simple.content).unwrap(),
    signed
  );
  assert_eq!(
    simple.tags,
    tags![["e", signed.id], ["p", signed.pubkey], ["k", 1]]
  );
  let article = article();
  let generic = ShareFactory::create(&article)
    .zap_split(splits())
    .await
    .unwrap();
  assert_eq!(generic.kind, 16);
  assert_eq!(
    generic.tags,
    tags![
      ["e", article.id],
      ["a", format!("30023:{}:blog", article.pubkey)],
      ["p", article.pubkey],
      ["k", 30023],
      ["zap", "author", "", 1]
    ]
  );
  let mut draft = blank_event_template(16);
  share::set_share_tags(&mut draft, &article, Some("event"), Some("author"));
  assert_eq!(
    draft.tags,
    tags![
      ["e", article.id, "event"],
      ["a", format!("30023:{}:blog", article.pubkey), "event"],
      ["p", article.pubkey, "author"],
      ["k", 30023]
    ]
  );
}

#[tokio::test]
async fn plain_reactions_and_nonreplaceable_highlights_omit_extra_tags() {
  let draft = HighlightFactory::create("source", &event(1)).await.unwrap();
  assert_eq!(draft.tags, tags![["e", "a".repeat(64)]]);
  let plain = ReactionFactory::create(&event(1), Reaction::Text("!".into()))
    .await
    .unwrap();
  let custom = ReactionFactory::create(&event(1), Reaction::Emoji(emoji()))
    .await
    .unwrap();
  assert_eq!(plain.content, "!");
  assert_eq!(custom.tags.len(), plain.tags.len() + 1);
  let chat =
    StreamChatMessageFactory::create(address(30311, "chat"), "#untagged", Default::default())
      .await
      .unwrap();
  assert_eq!(chat.tags.len(), 1);
}
