use super::{Identity, IdentityStatus};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseIdentity {
  pub name: String,
  pub domain: String,
  pub checked: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
  tag = "status",
  rename = "found",
  rename_all = "camelCase",
  try_from = "Identity"
)]
pub struct KnownIdentity {
  #[serde(flatten)]
  pub base: BaseIdentity,
  pub pubkey: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub relays: Option<Vec<String>>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub has_nip46: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub nip46_relays: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename = "error", try_from = "Identity")]
pub struct ErrorIdentity {
  #[serde(flatten)]
  pub base: BaseIdentity,
  pub error: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename = "missing", try_from = "Identity")]
pub struct MissingIdentity {
  #[serde(flatten)]
  pub base: BaseIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, try_from = "Identity")]
pub enum CheckedIdentity {
  Found(KnownIdentity),
  Error(ErrorIdentity),
  Missing(MissingIdentity),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("DNS identity fields do not match the requested status")]
pub struct InvalidIdentity;

impl TryFrom<Identity> for CheckedIdentity {
  type Error = InvalidIdentity;

  fn try_from(identity: Identity) -> Result<Self, InvalidIdentity> {
    let base = BaseIdentity {
      name: identity.name,
      domain: identity.domain,
      checked: identity.checked,
    };
    // A caller-supplied cache may return an inconsistent record. Never discard
    // a conflicting field just because the status selects a different branch.
    let no_hints =
      identity.relays.is_none() && identity.has_nip46.is_none() && identity.nip46_relays.is_none();
    match (identity.status, identity.pubkey, identity.error) {
      (IdentityStatus::Found, Some(pubkey), None) => Ok(Self::Found(KnownIdentity {
        base,
        pubkey,
        relays: identity.relays,
        has_nip46: identity.has_nip46,
        nip46_relays: identity.nip46_relays,
      })),
      (IdentityStatus::Missing, None, None) if no_hints => {
        Ok(Self::Missing(MissingIdentity { base }))
      }
      (IdentityStatus::Error, None, Some(error)) if no_hints => {
        Ok(Self::Error(ErrorIdentity { base, error }))
      }
      _ => Err(InvalidIdentity),
    }
  }
}

macro_rules! projection {
  ($name:ident, $variant:ident) => {
    impl std::ops::Deref for $name {
      type Target = BaseIdentity;

      fn deref(&self) -> &BaseIdentity {
        &self.base
      }
    }

    impl TryFrom<Identity> for $name {
      type Error = InvalidIdentity;

      fn try_from(identity: Identity) -> Result<Self, InvalidIdentity> {
        match CheckedIdentity::try_from(identity)? {
          CheckedIdentity::$variant(value) => Ok(value),
          _ => Err(InvalidIdentity),
        }
      }
    }
  };
}

projection!(KnownIdentity, Found);
projection!(MissingIdentity, Missing);
projection!(ErrorIdentity, Error);

#[cfg(test)]
mod tests {
  use super::*;
  use crate::loaders::{DnsIdentityLoader, DomainIdentityJson, get_identity_from_json};
  use serde_json::json;
  use std::sync::Arc;

  #[tokio::test]
  async fn checked_dns_identities_preserve_status_fields_and_wire_names() {
    let doc: DomainIdentityJson = serde_json::from_value(json!({
      "names": {"alice":"key"},
      "relays": {"key":["wss://read.example"]},
      "nip46": {"key":["wss://sign.example"]}
    }))
    .unwrap();
    let found = get_identity_from_json("alice", "example.com", &doc, 123);
    let missing = get_identity_from_json("bob", "example.com", &doc, 456);
    let mut loader = DnsIdentityLoader::new();
    loader.fetch = Arc::new(|_| Box::pin(async { Err("offline".into()) }));
    let error = loader.request_identity("_", "example.com").await;

    let known = KnownIdentity::try_from(found.clone()).unwrap();
    let base: &BaseIdentity = &known;
    assert_eq!(base.name, "alice");
    assert_eq!(known.domain, "example.com");
    assert_eq!(known.checked, 123);
    assert_eq!(known.pubkey, "key");
    assert_eq!(known.has_nip46, Some(true));
    assert_eq!(known.relays.unwrap(), ["wss://read.example"]);
    assert_eq!(known.nip46_relays.unwrap(), ["wss://sign.example"]);
    let absent = MissingIdentity::try_from(missing.clone()).unwrap();
    assert_eq!(absent.name, "bob");
    assert_eq!(absent.checked, 456);
    let failure = ErrorIdentity::try_from(error.clone()).unwrap();
    assert_eq!(failure.name, "_");
    assert_eq!(failure.error, "offline");

    assert_eq!(ErrorIdentity::try_from(found.clone()), Err(InvalidIdentity));
    assert_eq!(
      KnownIdentity::try_from(missing.clone()),
      Err(InvalidIdentity)
    );
    assert_eq!(
      MissingIdentity::try_from(error.clone()),
      Err(InvalidIdentity)
    );
    for raw in [found, missing, error] {
      let wire = serde_json::to_value(&raw).unwrap();
      let projected = CheckedIdentity::try_from(raw).unwrap();
      assert_eq!(serde_json::to_value(&projected).unwrap(), wire);
      assert_eq!(
        serde_json::from_value::<CheckedIdentity>(wire).unwrap(),
        projected
      );
    }
  }

  #[test]
  fn checked_dns_identities_reject_missing_and_conflicting_cached_fields() {
    let base = json!({"name":"_", "domain":"example.com", "checked":1});
    for fields in [
      json!({"status":"found"}),
      json!({"status":"error"}),
      json!({"status":"found","pubkey":"key","error":"offline"}),
      json!({"status":"missing","pubkey":"key"}),
      json!({"status":"missing","relays":[]}),
      json!({"status":"missing","hasNip46":false}),
      json!({"status":"error","error":"offline","nip46Relays":[]}),
    ] {
      let mut wire = base.clone();
      wire
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
      let raw: Identity = serde_json::from_value(wire.clone()).unwrap();
      assert_eq!(CheckedIdentity::try_from(raw), Err(InvalidIdentity));
      assert!(serde_json::from_value::<KnownIdentity>(wire.clone()).is_err());
      assert!(serde_json::from_value::<MissingIdentity>(wire.clone()).is_err());
      assert!(serde_json::from_value::<ErrorIdentity>(wire.clone()).is_err());
      assert!(serde_json::from_value::<CheckedIdentity>(wire).is_err());
    }
    let minimal =
      json!({"name":"_", "domain":"example.com", "checked":1, "status":"found", "pubkey":"key"});
    let known: KnownIdentity = serde_json::from_value(minimal.clone()).unwrap();
    assert_eq!(serde_json::to_value(known).unwrap(), minimal);
  }
}
