use super::*;

#[test]
fn connect_uri_matches_upstream_with_multiple_relays_and_redacts_secrets() {
  let original = WalletConnectUri {
    service: key(2).public_key(),
    relays: vec![
      "wss://relay.damus.io".into(),
      "wss://relay.snort.social".into(),
    ],
    secret: key(1).secret_key_hex(),
    lud16: Some("alice@example.com".into()),
  };
  let encoded = create_wallet_connect_uri(&original).unwrap();
  assert_eq!(
    encoded,
    format!(
      "nostr+walletconnect://{}?relay=wss%3A%2F%2Frelay.damus.io&relay=wss%3A%2F%2Frelay.snort.social&secret={}&lud16=alice%40example.com",
      original.service, original.secret
    )
  );
  let result = parse_wallet_connect_uri(&encoded).unwrap();
  assert_eq!(result.service, original.service);
  assert_eq!(result.secret, original.secret);
  assert_eq!(result.lud16, original.lud16);
  assert_eq!(
    result.relays,
    ["wss://relay.damus.io/", "wss://relay.snort.social/"]
  );
  assert!(!format!("{result:?}").contains(&result.secret));
  let single = format!(
    "nostr+walletconnect:{}?relay=wss://relay.example.com&secret={}",
    original.service, original.secret
  );
  let result = parse_wallet_connect_uri(&single).unwrap();
  assert_eq!(result.relays, ["wss://relay.example.com/"]);
  assert_eq!(result.lud16, None);
  assert!(
    create_wallet_connect_uri(&result)
      .unwrap()
      .ends_with(&result.secret)
  );
  assert_eq!(
    serde_json::from_value::<WalletConnectUri>(serde_json::to_value(&result).unwrap()).unwrap(),
    result
  );
}

#[test]
fn connect_uri_rejects_bad_scheme_missing_fields_and_invalid_keys() {
  let service = key(2).public_key();
  let secret = key(1).secret_key_hex();
  for invalid in [
    "invalid-url".to_owned(),
    "nostr+walletauth://wrong".to_owned(),
    format!("nostr+walletconnect://?relay=wss://relay.example&secret={secret}"),
    format!("nostr+walletconnect://{service}?secret={secret}"),
    format!("nostr+walletconnect://{service}?relay=wss://relay.example"),
    format!("nostr+walletconnect://{service}?relay=wss://relay.example&secret=invalid"),
  ] {
    assert!(parse_wallet_connect_uri(&invalid).is_err());
  }
  let mut parts = WalletConnectUri {
    service: String::new(),
    secret,
    relays: relays(),
    lud16: None,
  };
  assert!(create_wallet_connect_uri(&parts).is_err());
  parts.service = service;
  parts.secret.clear();
  assert!(create_wallet_connect_uri(&parts).is_err());
}

fn minimal() -> WalletAuthUri {
  WalletAuthUri {
    client: key(1).public_key(),
    relays: vec!["wss://relay.example.com/v1".into()],
    ..Default::default()
  }
}

#[test]
fn auth_uri_handles_minimal_named_multiple_and_full_options() {
  let mut parts = minimal();
  assert_eq!(validate_wallet_auth_uri(&parts), Ok(()));
  let uri = create_wallet_auth_uri(&parts).unwrap();
  assert_eq!(
    uri,
    format!(
      "nostr+walletauth://{}?relay=wss%3A%2F%2Frelay.example.com%2Fv1",
      parts.client
    )
  );
  assert_eq!(parse_wallet_auth_uri(&uri).unwrap(), parts);
  parts.wallet_name = Some("alby".into());
  parts.budget_renewal = Some("never".into());
  let uri = create_wallet_auth_uri(&parts).unwrap();
  assert!(uri.starts_with("nostr+walletauth+alby://"));
  assert!(!uri.contains("budget_renewal"));
  assert_eq!(
    parse_wallet_auth_uri(&uri).unwrap().wallet_name,
    parts.wallet_name
  );
  parts.relays.push("wss://relay2.example.com/".into());
  parts.name = Some("TestApp".into());
  parts.icon = Some("https://example.com/icon.png".into());
  parts.return_to = Some("https://example.com/callback".into());
  parts.state = Some("ab".repeat(16));
  parts.expires_at = Some(unix_now() + 1000);
  parts.max_amount = Some(1_000_000);
  parts.budget_renewal = Some("daily".into());
  parts.methods = vec!["pay_invoice".into(), "get_balance".into()];
  parts.optional_methods = vec!["get_info".into()];
  parts.notifications = vec!["payment_received".into(), "payment_sent".into()];
  parts.isolated = Some(true);
  parts.metadata = Some(json!({"description":"Test app"}));
  let encoded = create_wallet_auth_uri(&parts).unwrap();
  assert!(encoded.contains("request_methods=pay_invoice+get_balance"));
  assert!(encoded.contains("notification_types=payment_received+payment_sent"));
  assert!(encoded.contains("metadata=%257B%2522description%2522%253A%2522Test%2520app%2522%257D"));
  assert_eq!(parse_wallet_auth_uri(&encoded).unwrap(), parts);
  assert_eq!(
    parse_wallet_auth_uri(&encoded.replace("budget_renewal", "renewal_period")).unwrap(),
    parts
  );
  assert!(!format!("{parts:?}").contains(&"ab".repeat(16)));
  let single = format!(
    "nostr+walletauth://{}?relay=wss://relay.example.com&metadata=%7B%22description%22%3A%22Test%20app%22%7D&expires_at=1735689600",
    parts.client
  );
  let result = parse_wallet_auth_uri(&single).unwrap();
  assert_eq!(result.metadata, parts.metadata);
  assert_eq!(result.relays, ["wss://relay.example.com/"]);
  assert_eq!(result.expires_at, Some(1735689600));
}

#[test]
fn auth_uri_rejects_malformed_and_expired_parameters() {
  let valid = create_wallet_auth_uri(&minimal()).unwrap();
  for invalid in [
    "invalid-url".to_owned(),
    "nostr+walletconnect://wrong".into(),
    "nostr+walletauth://?relay=wss://relay.example.com".into(),
    format!("nostr+walletauth://{}", minimal().client),
    format!("{valid}&metadata=invalid-json"),
    format!("{valid}&expires_at=bad"),
    format!("{valid}&max_amount=bad"),
  ] {
    assert!(parse_wallet_auth_uri(&invalid).is_err());
  }
  for invalid in [
    WalletAuthUri {
      client: String::new(),
      ..minimal()
    },
    WalletAuthUri {
      relays: vec![],
      ..minimal()
    },
    WalletAuthUri {
      expires_at: Some(unix_now() - 3600),
      ..minimal()
    },
    WalletAuthUri {
      max_amount: Some(-1000),
      ..minimal()
    },
    WalletAuthUri {
      budget_renewal: Some("invalid".into()),
      ..minimal()
    },
    WalletAuthUri {
      wallet_name: Some("alby?inject".into()),
      ..minimal()
    },
  ] {
    assert!(validate_wallet_auth_uri(&invalid).is_err());
    assert!(create_wallet_auth_uri(&invalid).is_err());
  }
}
