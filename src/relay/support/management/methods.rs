use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{ManagedEvent, ManagedIp, ManagedPubkey};

#[derive(Debug, Clone, Copy, Serialize)]
pub struct RelayRpcRequest<'a> {
  pub method: &'a str,
  pub params: &'a [Value],
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RelayRpcSuccess<T> {
  pub result: T,
  #[serde(default)]
  pub error: (),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RelayRpcFailure {
  pub error: String,
  #[serde(default)]
  pub result: (),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum RelayRpcResponse<T> {
  Failure(RelayRpcFailure),
  Success(RelayRpcSuccess<T>),
}

impl<T: DeserializeOwned> RelayRpcResponse<T> {
  pub fn from_value(mut data: Value) -> std::result::Result<Self, String> {
    if let Some(error) = data.get("error").filter(|v| match v {
      Value::Null | Value::Bool(false) => false,
      Value::Number(number) => number.as_f64() != Some(0.0),
      Value::String(message) => !message.is_empty(),
      _ => true,
    }) {
      let error = error
        .as_str()
        .map_or_else(|| error.to_string(), str::to_owned);
      return Ok(Self::Failure(RelayRpcFailure { error, result: () }));
    }
    let result = data
      .get_mut("result")
      .ok_or("Missing relay management result")?;
    let result = serde_json::from_value(result.take()).map_err(|e| e.to_string())?;
    Ok(Self::Success(RelayRpcSuccess { result, error: () }))
  }
}

pub trait RelayManagementMethod {
  type Response: DeserializeOwned;
  const NAME: &'static str;
  fn params(&self) -> Vec<Value>;
}

macro_rules! query {
  ($name:ident,$method:literal,$item:ty) => {
    #[derive(Debug, Clone, Copy)]
    pub struct $name;
    impl RelayManagementMethod for $name {
      type Response = Vec<$item>;
      const NAME: &'static str = $method;
      fn params(&self) -> Vec<Value> {
        Vec::new()
      }
    }
  };
}

query!(SupportedMethodsMethod, "supportedmethods", String);
query!(ListBannedPubkeysMethod, "listbannedpubkeys", ManagedPubkey);
query!(
  ListAllowedPubkeysMethod,
  "listallowedpubkeys",
  ManagedPubkey
);
query!(
  ListEventsNeedingModerationMethod,
  "listeventsneedingmoderation",
  ManagedEvent
);
query!(ListBannedEventsMethod, "listbannedevents", ManagedEvent);
query!(ListAllowedKindsMethod, "listallowedkinds", u64);
query!(ListBlockedIpsMethod, "listblockedips", ManagedIp);

macro_rules! moderation {
  ($name:ident,$method:literal,$target:ident) => {
    #[derive(Debug, Clone, Copy)]
    pub struct $name<'a> {
      pub $target: &'a str,
      pub reason: Option<&'a str>,
    }
    impl RelayManagementMethod for $name<'_> {
      type Response = bool;
      const NAME: &'static str = $method;
      fn params(&self) -> Vec<Value> {
        let mut params = vec![Value::from(self.$target)];
        if let Some(reason) = self.reason.filter(|s| !s.is_empty()) {
          params.push(Value::from(reason));
        }
        params
      }
    }
  };
}

moderation!(BanPubkeyMethod, "banpubkey", pubkey);
moderation!(AllowPubkeyMethod, "allowpubkey", pubkey);
moderation!(AllowEventMethod, "allowevent", id);
moderation!(BanEventMethod, "banevent", id);
moderation!(BlockIpMethod, "blockip", ip);

macro_rules! change {
  ($name:ident $(<$a:lifetime>)?, $method:literal, $value:ty) => {
    #[derive(Debug, Clone, Copy)]
    pub struct $name $(<$a>)? (pub $value);
    impl $(<$a>)? RelayManagementMethod for $name $(<$a>)? {
      type Response = bool;
      const NAME: &'static str = $method;
      fn params(&self) -> Vec<Value> {
        vec![self.0.into()]
      }
    }
  };
}

change!(ChangeRelayNameMethod<'a>, "changerelayname", &'a str);
change!(
  ChangeRelayDescriptionMethod<'a>,
  "changerelaydescription",
  &'a str
);
change!(ChangeRelayIconMethod<'a>, "changerelayicon", &'a str);
change!(AllowKindMethod, "allowkind", u64);
change!(DisallowKindMethod, "disallowkind", u64);
change!(UnblockIpMethod<'a>, "unblockip", &'a str);
