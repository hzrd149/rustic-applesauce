use super::*;

fn public_edit() -> AsyncOperation<CachedEvent, &'static str> {
  operation(|draft: CachedEvent| {
    Box::pin(async move {
      let mut wire = draft.into_event();
      wire.tags.push(strings(&["alt", "edited"]));
      Ok(wire.into())
    })
  })
}

#[tokio::test]
async fn event_pipelines_carry_only_missing_preserved_values_of_the_same_kind() {
  assert_eq!(
    PRESERVE_EVENT_SYMBOLS,
    [
      ENCRYPTED_CONTENT_SYMBOL,
      GIFT_WRAP_SYMBOL,
      SEAL_SYMBOL,
      RUMOR_SYMBOL
    ]
  );
  let mut draft = CachedEvent::new(event(10000));
  set_hidden_tags_cache(&mut draft, vec![strings(&["p", "private"])]).unwrap();
  set_cached_value(&mut draft, "discard", true);
  for key in [GIFT_WRAP_SYMBOL, SEAL_SYMBOL, RUMOR_SYMBOL] {
    set_cached_value(&mut draft, key, "original");
  }
  let pipeline = event_pipe(vec![
    None,
    Some(public_edit()),
    Some(operation(|e: CachedEvent| {
      Box::pin(async move {
        let mut next = CachedEvent::from(e.into_event());
        set_cached_value(&mut next, RUMOR_SYMBOL, "updated");
        Ok(next)
      })
    })),
  ]);
  let result = pipeline(draft.clone()).await.unwrap();
  assert_eq!(result.tags, [strings(&["alt", "edited"])]);
  assert_eq!(get_encrypted_content(&result), Some(r#"[["p","private"]]"#));
  assert_eq!(
    get_hidden_tags(&result).unwrap(),
    [strings(&["p", "private"])]
  );
  assert_eq!(
    get_cached_value::<&str>(&result, GIFT_WRAP_SYMBOL),
    Some(&"original")
  );
  assert_eq!(
    get_cached_value::<&str>(&result, SEAL_SYMBOL),
    Some(&"original")
  );
  assert_eq!(
    get_cached_value::<&str>(&result, RUMOR_SYMBOL),
    Some(&"updated")
  );
  assert!(!result.cache().contains("discard"));
  let transform = event_pipe::<&str>(vec![Some(operation(|_| {
    Box::pin(async { Ok(CachedEvent::new(event(13))) })
  }))]);
  let transformed = transform(result).await.unwrap();
  assert_eq!(transformed.kind, 13);
  assert!(transformed.cache().is_empty());
  let preserving = pipe_from_async_array(vec![public_edit()], &["discard"]);
  let result = preserving(draft.clone()).await.unwrap();
  assert!(result.cache().contains("discard"));
  assert!(!result.cache().contains(SEAL_SYMBOL));
  let identity = pipe_from_async_array::<()>(vec![], &[]);
  assert!(identity(draft).await.unwrap().cache().contains("discard"));
}

#[tokio::test]
async fn tag_and_value_pipelines_await_steps_in_order_and_short_circuit_errors() {
  assert_eq!(identity(1), 1);
  assert_eq!(skip()(2), 2);
  let add = operation(|v: usize| Box::pin(async move { Ok::<_, &str>(v + 1) }));
  let double = operation(|v: usize| Box::pin(async move { Ok(v * 2) }));
  assert_eq!(pipe(2, &[add.clone(), double.clone()]).await, Ok(6));
  let fail = operation(|_| Box::pin(async { Err("stop") }));
  assert_eq!(pipe(2, &[add, fail, double]).await, Err("stop"));
  let pipeline = tag_pipe::<()>(vec![
    None,
    Some(operation(|mut tags: Tags| {
      Box::pin(async move {
        tags.push(strings(&["p", "user"]));
        Ok(tags)
      })
    })),
  ]);
  assert_eq!(pipeline(vec![]).await.unwrap(), [strings(&["p", "user"])]);
  let rejected = event_pipe(vec![
    Some(operation(|_| Box::pin(async { Err("no") }))),
    Some(public_edit()),
  ]);
  assert_eq!(rejected(event(1).into()).await.unwrap_err(), "no");
}

#[tokio::test]
async fn encrypted_plaintext_is_private_and_carried_across_public_edits() {
  let wire = Event {
    content: "ciphertext".into(),
    ..event(4)
  };
  let mut draft = CachedEvent::from(wire.clone());
  set_encrypted_content_cache(&mut draft, "decrypted-plaintext".into());
  assert_eq!(get_encrypted_content(&draft), Some("decrypted-plaintext"));
  assert_eq!(get_hidden_content(&draft), None);
  assert_eq!(json!(draft), json!(wire));
  assert!(!format!("{draft:?}").contains("decrypted-plaintext"));
  let spread = CachedEvent::from(draft.clone().into_event());
  assert!(!spread.cache().contains(ENCRYPTED_CONTENT_SYMBOL));
  let edited = event_pipe(vec![Some(public_edit())])(draft).await.unwrap();
  assert_eq!(edited.tags, [strings(&["alt", "edited"])]);
  assert_eq!(get_encrypted_content(&edited), Some("decrypted-plaintext"));
  assert_eq!(edited.content, "ciphertext");
  let mut contacts = CachedEvent::new(event(3));
  enable_hidden_contacts(&mut contacts);
  set_hidden_tags_cache(&mut contacts, vec![strings(&["p", "private"])]).unwrap();
  let edited_contacts = event_pipe(vec![Some(public_edit())])(contacts)
    .await
    .unwrap();
  assert_eq!(
    get_hidden_tags(&edited_contacts).unwrap(),
    [strings(&["p", "private"])]
  );
  assert!(edited_contacts.cache().contains(HIDDEN_CONTACTS_SYMBOL));
  assert_eq!(
    get_hidden_content(&edited_contacts),
    Some(r#"[["p","private"]]"#)
  );
  let mut unsupported = CachedEvent::new(event(3));
  set_cached_value(&mut unsupported, HIDDEN_TAGS_SYMBOL, Vec::<Tag>::new());
  assert_eq!(get_hidden_tags(&unsupported), None);
}
