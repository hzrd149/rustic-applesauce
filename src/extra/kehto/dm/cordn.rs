use super::*;
use crate::signers::{PrivateKeySigner, verify_event};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

#[derive(Clone)]
pub struct KehtoCordnCoordinatorOptions {
  pub coordinator_pubkey: String,
  pub relays: Vec<String>,
  pub owner_pubkey: String,
  pub signer: Arc<dyn Signer>,
  pub timeout_ms: Option<u64>,
  pub verify_event: Option<TransportVerifier>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CordnWelcome {
  pub kp_ref: String,
  pub welcome_64: String,
  pub at: i64,
  pub after: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CordnConsumedWelcome {
  pub kp_ref: String,
  pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CordnKeyPackage {
  pub pk: String,
  pub kp_ref: String,
  pub event: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CordnKeyPackageSummary {
  pub pk: String,
  pub kp_ref: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CordnGroupMessage {
  pub gid: String,
  pub msg_64: String,
  pub cursor: i64,
  pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CordnMessageAcknowledgement {
  pub gid: String,
  pub cursor: i64,
  pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CordnGroupQuery {
  pub gid: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub after: Option<i64>,
}

#[derive(Clone)]
pub struct KehtoCordnCoordinator {
  account: KehtoCvmTransport,
  ephemeral: KehtoCvmTransport,
  server: CvmServer,
  closed: ApprovalSignal,
}

pub fn create_cordn_coordinator(
  context: &KehtoContext,
  options: KehtoCordnCoordinatorOptions,
) -> KehtoResult<KehtoCordnCoordinator> {
  let valid = |key: &str| helpers::is_hex_key(key) && !key.bytes().any(|b| b.is_ascii_uppercase());
  if !valid(&options.owner_pubkey) || !valid(&options.coordinator_pubkey) {
    return Err(KehtoError::Invalid(
      "Cordn requires hex account and coordinator public keys",
    ));
  }
  if !options.signer.supports_nip44() {
    return Err(KehtoError::Invalid("Cordn account signer requires NIP-44"));
  }
  let relays = helpers::merge_relay_sets(options.relays);
  if relays.is_empty() {
    return Err(KehtoError::Invalid(
      "Cordn requires explicit WebSocket relays",
    ));
  }
  let cvm = KehtoCvmOptions {
    default_relays: relays,
    timeout_ms: Some(options.timeout_ms.unwrap_or(12000)),
    client_info: Some(json!({"name":"applesauce-cordn","version":"1.0.0"})),
    ..Default::default()
  };
  cvm::validated_timeout(cvm.timeout_ms)?;
  let verify = options
    .verify_event
    .unwrap_or_else(|| Arc::new(verify_event));
  let ephemeral = Arc::new(PrivateKeySigner::new());
  let ephemeral = cvm::authenticated_transport(
    context,
    cvm.clone(),
    ephemeral.public_key(),
    ephemeral,
    verify.clone(),
  );
  let account =
    cvm::authenticated_transport(context, cvm, options.owner_pubkey, options.signer, verify);
  let server = CvmServer {
    pubkey: options.coordinator_pubkey,
    ..Default::default()
  };
  account.plan_request(&server)?;
  Ok(KehtoCordnCoordinator {
    account,
    ephemeral,
    server,
    closed: ApprovalSignal::new(),
  })
}

fn valid_integer(number: i64) -> bool {
  number.unsigned_abs() <= 9_007_199_254_740_991
}

fn parse<T: DeserializeOwned>(value: &Value, reason: &'static str) -> KehtoResult<T> {
  serde_json::from_value(value.clone()).map_err(|_| KehtoError::Invalid(reason))
}

impl KehtoCordnCoordinator {
  async fn call(
    &self,
    transport: &KehtoCvmTransport,
    name: &str,
    args: Value,
  ) -> KehtoResult<Value> {
    if self.closed.is_cancelled() {
      return Err(KehtoError::Closed);
    }
    let request = json!({"jsonrpc":"2.0","id":name,"method":"tools/call","params":{"name":name,"arguments":args}});
    let options = CvmRequestOptions {
      initialize: true,
      ..Default::default()
    };
    let result = async {
      let response = transport
        .request(&self.server, request, &options, &self.closed)
        .await?;
      if let Some(error) = response.get("error") {
        return Err(KehtoError::Failure(
          error["message"]
            .as_str()
            .unwrap_or("Cordn coordinator rejected request")
            .to_owned(),
        ));
      }
      let result = &response["result"];
      if result["isError"] == true {
        let text = result["content"]
          .as_array()
          .into_iter()
          .flatten()
          .filter(|part| part["type"] == "text")
          .filter_map(|part| part["text"].as_str())
          .filter(|part| !part.is_empty())
          .collect::<Vec<_>>()
          .join("\n");
        return Err(KehtoError::Failure(if text.is_empty() {
          format!("Cordn coordinator rejected {name}")
        } else {
          text
        }));
      }
      let content = &result["structuredContent"];
      if !content.is_object() {
        return Err(KehtoError::Failure(format!(
          "Invalid Cordn {name} response"
        )));
      }
      Ok(content.clone())
    }
    .await;
    if result.is_err() {
      self.close();
    }
    result
  }

  pub async fn list_key_packages(&self) -> KehtoResult<Vec<CordnKeyPackageSummary>> {
    let result = self.call(&self.ephemeral, "kp_list", json!({})).await?;
    parse(&result["keyPackages"], "Invalid Cordn key-package listing")
  }

  pub async fn publish_key_package(
    &self,
    reference: &str,
    package_base64: &str,
  ) -> KehtoResult<()> {
    self
      .call(
        &self.account,
        "kp_publish",
        json!({"kp_ref":reference,"kp_64":package_base64}),
      )
      .await
      .map(drop)
  }

  pub async fn fetch_welcomes(
    &self,
    consumed: &[CordnConsumedWelcome],
  ) -> KehtoResult<Vec<CordnWelcome>> {
    let args = if consumed.is_empty() {
      json!({})
    } else {
      json!({"consumed":consumed})
    };
    let result = self.call(&self.account, "welcome_take", args).await?;
    let reason = "Invalid Cordn welcomes";
    let welcomes: Vec<CordnWelcome> = parse(&result["welcomes"], reason)?;
    if welcomes
      .iter()
      .any(|w| !valid_integer(w.at) || w.after.is_some_and(|n| !valid_integer(n)))
    {
      return Err(KehtoError::Invalid(reason));
    }
    Ok(welcomes)
  }

  pub async fn consume_key_package(
    &self,
    identifier: &str,
  ) -> KehtoResult<Option<CordnKeyPackage>> {
    let result = self
      .call(&self.ephemeral, "kp_take", json!({"id":identifier}))
      .await?;
    let reason = "Invalid Cordn key package";
    let data = result
      .get("keyPackage")
      .ok_or(KehtoError::Invalid(reason))?;
    if data.is_null() {
      return Ok(None);
    }
    if data["event"].is_null()
      || data["event"] == false
      || data["event"] == ""
      || data["event"] == 0
    {
      return Err(KehtoError::Invalid(reason));
    }
    parse(data, reason).map(Some)
  }

  pub async fn store_welcome(
    &self,
    target: &str,
    reference: &str,
    welcome_base64: &str,
    after: Option<i64>,
  ) -> KehtoResult<()> {
    let mut args = json!({"target_pk":target,"kp_ref":reference,"welcome_64":welcome_base64});
    if let Some(cursor) = after {
      args["after"] = json!(cursor);
    }
    self
      .call(&self.ephemeral, "welcome_store", args)
      .await
      .map(drop)
  }

  pub async fn post_message(
    &self,
    group: &str,
    message_base64: &str,
  ) -> KehtoResult<CordnMessageAcknowledgement> {
    let result = self
      .call(
        &self.ephemeral,
        "msg_post",
        json!({"gid":group,"msg_64":message_base64}),
      )
      .await?;
    let reason = "Invalid Cordn message acknowledgement";
    let ack: CordnMessageAcknowledgement = parse(&result, reason)?;
    if ack.gid != group || !valid_integer(ack.at) || !valid_integer(ack.cursor) {
      return Err(KehtoError::Invalid(reason));
    }
    Ok(ack)
  }

  pub async fn fetch_messages(
    &self,
    groups: &[CordnGroupQuery],
  ) -> KehtoResult<Vec<CordnGroupMessage>> {
    let result = self
      .call(&self.ephemeral, "msg_fetch_many", json!({"groups":groups}))
      .await?;
    let reason = "Invalid Cordn messages";
    let messages: Vec<CordnGroupMessage> = parse(&result["messages"], reason)?;
    if messages.iter().any(|m| {
      !valid_integer(m.cursor) || !valid_integer(m.at) || !groups.iter().any(|g| g.gid == m.gid)
    }) {
      return Err(KehtoError::Invalid(reason));
    }
    Ok(messages)
  }

  pub fn close(&self) {
    self.closed.cancel();
    self.account.dispose();
    self.ephemeral.dispose();
  }
}
