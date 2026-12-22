use super::*;
use serde_json::json;

fn relays() -> Vec<String> {
  vec![
    "wss://one.example".into(),
    "ws://two.example/path?x=3".into(),
  ]
}

#[test]
fn connect_metadata_permissions_errors_and_method_names_match_the_wire() {
  let permissions = build_signing_permissions(&[1, 0, 10002]);
  assert_eq!(
    permissions,
    [
      "get_public_key",
      "sign_event:1",
      "sign_event:0",
      "sign_event:10002"
    ]
  );
  assert_eq!(build_signing_permissions(&[]), ["get_public_key"]);
  let metadata = NostrConnectAppMetadata {
    name: Some("A + B".into()),
    url: Some("https://example.com".into()),
    image: Some("https://example.com/a.png".into()),
    permissions: Some(permissions),
  };
  assert_eq!(
    create_connect_metadata(Some(&metadata)).unwrap(),
    r#"{"name":"A + B","url":"https://example.com","image":"https://example.com/a.png"}"#
  );
  assert_eq!(create_connect_metadata(None), None);
  assert_eq!(
    create_connect_metadata(Some(&NostrConnectAppMetadata {
      name: Some("".into()),
      permissions: Some(vec!["ping".into()]),
      ..Default::default()
    })),
    None
  );
  for method in [
    "get_public_key",
    "sign_event",
    "ping",
    "nip04_encrypt",
    "nip04_decrypt",
    "nip44_encrypt",
    "nip44_decrypt",
    "switch_relays",
  ] {
    let permission: Permission = serde_json::from_value(json!(method)).unwrap();
    assert_eq!(serde_json::to_value(permission).unwrap(), method);
    let parsed: NostrConnectMethod = serde_json::from_value(json!(method)).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), method);
  }
  for method in ["connect", "create_account", "logout"] {
    let parsed: NostrConnectMethod = serde_json::from_value(json!(method)).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), method);
  }
  assert!(is_nip04("SGVsbG8=?iv=AAAAAAAAAAAAAAAAAAAAAA=="));
  assert!(!is_nip04("hello"));
  let mut response: NostrConnectResponse =
    serde_json::from_value(json!({"id":"1","error":"oops"})).unwrap();
  assert!(is_error_response(&response));
  response.error = Some("".into());
  assert!(!is_error_response(&response));
  response.error = None;
  assert!(!is_error_response(&response));
}

#[test]
fn connection_uris_match_typescript_order_escaping_and_legacy_secret_aliases() {
  let key = "11".repeat(32);
  let secret = "clé #1";
  let endpoints = "relay=wss%3A%2F%2Fone.example&relay=ws%3A%2F%2Ftwo.example%2Fpath%3Fx%3D3";
  let expected = format!("bunker://{key}?{endpoints}&secret=cl%C3%A9+%231");
  let bunker: BunkerUri =
    serde_json::from_value(json!({"remote":key, "relays":relays(), "secret":secret})).unwrap();
  assert_eq!(create_bunker_uri(&bunker).unwrap(), expected);
  assert_eq!(parse_bunker_uri(&expected).unwrap(), bunker);
  assert!(!format!("{bunker:?}").contains(secret));
  let both: BunkerUri = serde_json::from_value(
    json!({"remote":key,"relays":relays(),"secret":"old","bunkerSecret":secret}),
  )
  .unwrap();
  assert_eq!(both, bunker);
  let bare = parse_bunker_uri(&format!("bunker:{key}?{endpoints}")).unwrap();
  assert_eq!(
    create_bunker_uri(&bare).unwrap(),
    format!("bunker://{key}?{endpoints}")
  );
  let mut client: NostrConnectUri =
    serde_json::from_value(json!({"client":key,"relays":relays(),"secret":secret})).unwrap();
  assert!(!format!("{client:?}").contains(secret));
  assert_eq!(
    parse_nostr_connect_uri(&create_nostr_connect_uri(&client).unwrap()).unwrap(),
    client
  );
  let both: NostrConnectUri = serde_json::from_value(
    json!({"client":key,"relays":relays(),"secret":"old","connectSecret":secret}),
  )
  .unwrap();
  assert_eq!(both, client);
  client.metadata = Some(NostrConnectAppMetadata {
    name: Some("A + B".into()),
    url: Some("https://example.com".into()),
    image: Some("https://example.com/a.png".into()),
    permissions: Some(build_signing_permissions(&[1])),
  });
  let expected = format!(
    "nostrconnect://{key}?secret=cl%C3%A9+%231&name=A+%2B+B&url=https%3A%2F%2Fexample.com&image=https%3A%2F%2Fexample.com%2Fa.png&perms=get_public_key%2Csign_event%3A1&{endpoints}"
  );
  assert_eq!(create_nostr_connect_uri(&client).unwrap(), expected);
  assert_eq!(parse_nostr_connect_uri(&expected).unwrap(), client);
  client.metadata = Some(NostrConnectAppMetadata::default());
  assert!(
    parse_nostr_connect_uri(&create_nostr_connect_uri(&client).unwrap())
      .unwrap()
      .metadata
      .is_none()
  );
  client.connect_secret.clear();
  assert!(create_nostr_connect_uri(&client).is_err());
  assert!(
    serde_json::from_value::<NostrConnectUri>(json!({"client":key,"relays":relays()})).is_err()
  );
  assert!(parse_nostr_connect_uri(&format!("nostrconnect://{key}?{endpoints}")).is_err());
  assert!(parse_nostr_connect_uri(&format!("nostrconnect://{key}?{endpoints}&secret=")).is_err());
}

#[test]
fn connection_uri_rejects_malformed_keys_relays_and_credentials() {
  let key = "01".repeat(32);
  for uri in [
    "invalid".to_owned(),
    "bunker://bad?relay=wss://example.test".into(),
    format!("bunker://{key}"),
    format!("https://{key}?relay=wss://example.test"),
    format!("bunker://{key}?relay=https://example.test"),
    format!("bunker://{key}?relay=wss://user@example.test"),
    format!("bunker://{key}?relay=bad"),
    format!("bunker://user@{key}?relay=wss://example.test"),
    format!("bunker://:pass@{key}?relay=wss://example.test"),
    format!("bunker://{key}:123?relay=wss://example.test"),
  ] {
    assert!(parse_bunker_uri(&uri).is_err());
  }
}

#[test]
fn session_tlv_matches_typescript_including_utf8_secret_and_ordered_relays() {
  let key = "11".repeat(32);
  let client_key = "22".repeat(32);
  let secret = "clé #1";
  let session:Nbunksec = serde_json::from_value(json!({"remote":key,"clientKey":client_key,"relays":relays(),"secret":secret,"bunkerSecret":secret})).unwrap();
  let encoded = "nbunksec1qqspzyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zygpyq3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyqs3waehxw309ahkuefwv4uxzmtsd3jsyxthwvaz7tm5wahjuetcv9khqmr99acxzarg8aur6vcrqa3kesafyq3nz958d5n";
  assert_eq!(create_nbunksec(&session).unwrap(), encoded);
  assert_eq!(parse_nbunksec(encoded).unwrap(), session);
  let decoded = decode_nbunksec(encoded).unwrap();
  assert_eq!(decoded.pubkey, key);
  assert_eq!(decoded.local_key, client_key);
  assert_eq!(decoded.relays, relays());
  assert_eq!(decoded.secret.as_deref(), Some(secret));
  assert_eq!(encode_nbunksec(&decoded).unwrap(), encoded);
  for debug in [format!("{session:?}"), format!("{decoded:?}")] {
    assert!(!debug.contains(secret));
    assert!(!debug.contains(&client_key));
  }
  let mut session = session;
  session.bunker_secret = None;
  assert_eq!(
    parse_nbunksec(&create_nbunksec(&session).unwrap()).unwrap(),
    session
  );
  assert!(
    serde_json::to_value(&session)
      .unwrap()
      .get("bunkerSecret")
      .is_none()
  );
}

#[test]
fn session_tlv_rejects_truncated_duplicate_malformed_or_oversized_entries() {
  let mut session = Nbunksec {
    remote: "bad".into(),
    client_key: "bad".into(),
    relays: relays(),
    bunker_secret: None,
  };
  assert_eq!(
    create_nbunksec(&session),
    Err(SignerError::InvalidPublicKey)
  );
  session.remote = "01".repeat(32);
  assert_eq!(
    create_nbunksec(&session),
    Err(SignerError::InvalidPrivateKey)
  );
  session.client_key = "02".repeat(32);
  session.relays.clear();
  assert_eq!(create_nbunksec(&session), Err(SignerError::InvalidData));
  let raw = encode_session(&session.remote, &session.client_key, &[], None).unwrap();
  assert_eq!(parse_nbunksec(&raw), Err(SignerError::InvalidData));
  session.relays = vec![format!("wss://example.test/{}", "a".repeat(256))];
  assert!(create_nbunksec(&session).is_err());
  session.relays = vec!["wss://example.test/".to_owned(); 80];
  assert!(create_nbunksec(&session).is_err());
  let wrong_prefix = bech32::encode::<Bech32>(Hrp::parse("npub").unwrap(), &[0; 32]).unwrap();
  assert!(decode_nbunksec(&wrong_prefix).is_err());
  assert!(decode_nbunksec("nbunksec1invalid").is_err());
  let mut key = Vec::new();
  field(&mut key, 0, &[0; 32]).unwrap();
  for data in [
    vec![],
    vec![0],
    vec![0, 32],
    vec![1, 0],
    vec![2, 1, 255],
    vec![3, 0, 3, 0],
    vec![4, 0],
    key.clone(),
    [key.clone(), key].concat(),
  ] {
    let encoded = bech32::encode::<Bech32>(NBUNKSEC, &data).unwrap();
    assert!(decode_nbunksec(&encoded).is_err());
  }
}

#[test]
fn connection_builders_reject_incomplete_or_unencodable_sessions() {
  let key = "11".repeat(32);
  for (key, relays) in [("invalid".to_owned(), relays()), (key.clone(), vec![])] {
    let bunker = BunkerUri {
      remote: key.clone(),
      relays: relays.clone(),
      bunker_secret: None,
    };
    let client = NostrConnectUri {
      client: key,
      relays,
      connect_secret: "ok".into(),
      metadata: None,
    };
    assert!(create_bunker_uri(&bunker).is_err());
    assert!(create_nostr_connect_uri(&client).is_err());
  }
  assert!(parse_nostr_connect_uri("bunker:wrong").is_err());
  assert!(parse_nbunksec("bad session").is_err());
  assert!(encode_session(&key, &key, &relays(), Some(&"x".repeat(256))).is_err());
  let invalid = bech32::encode::<Bech32>(NBUNKSEC, &[3, 1, 255]).unwrap();
  assert!(decode_nbunksec(&invalid).is_err());
}

#[test]
fn connect_method_specific_parameters_validate_the_wire_shape_and_result_types() {
  let request = NostrConnectRequest {
    id: "1".into(),
    method: NostrConnectMethod::Connect,
    params: ["remote", "secret", "ping", r#"{"name":"App"}"#]
      .map(String::from)
      .to_vec(),
  };
  assert!(matches!(
    request.parameters().unwrap(),
    ConnectRequestParams::Connect {
      remote: "remote",
      secret: Some("secret"),
      permissions: Some("ping"),
      metadata: Some(r#"{"name":"App"}"#)
    }
  ));
  let request: NostrConnectRequest = serde_json::from_value(json!({
    "id":"a","method":"create_account","params":["alice","example.test","email","get_public_key"]
  }))
  .unwrap();
  assert!(matches!(
    request.parameters().unwrap(),
    ConnectRequestParams::CreateAccount {
      username: "alice",
      domain: "example.test",
      email: Some("email"),
      permissions: Some("get_public_key")
    }
  ));
  let mut request = request;
  request.params.push("extra".into());
  assert_eq!(request.parameters().err(), Some(SignerError::InvalidData));
  request.method = NostrConnectMethod::Connect;
  assert_eq!(request.parameters().err(), Some(SignerError::InvalidData));
  request.method = NostrConnectMethod::Unknown;
  assert_eq!(request.parameters().err(), Some(SignerError::Unsupported));
  let err = NostrConnectErrorResponse {
    id: "a".into(),
    result: "auth_url".into(),
    error: "https://login.example".into(),
  };
  let response: NostrConnectResponse = err.into();
  assert_eq!(response.id, "a");
  assert_eq!(response.result, "auth_url");
  assert!(is_error_response(&response));
  let value = ConnectResponseResults::Relays(Some(relays()));
  assert_eq!(serde_json::to_value(value).unwrap(), json!(relays()));
  assert_eq!(
    serde_json::to_value(ConnectResponseResults::Relays(None)).unwrap(),
    Value::Null
  );
  assert_eq!(
    serde_json::to_value(ConnectResponseResults::Text("ack".into())).unwrap(),
    "ack"
  );
}
