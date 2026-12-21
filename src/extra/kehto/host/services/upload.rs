use super::*;
use serde::Deserialize;

const MAX_REQUESTS: usize = 4096;
const MAX_BYTES: usize = 100 * 1024 * 1024;

// Request ids stay spent after completion, including for rejected requests.
// This bound also limits the number of retained status records per window.
fn reserve_request(requests: &mut HashSet<String>, id: &str) -> KehtoResult<()> {
  if requests.contains(id) {
    return Err(KehtoError::Invalid("duplicate request id"));
  }
  if requests.len() >= MAX_REQUESTS {
    return Err(KehtoError::Invalid("upload request limit reached"));
  }
  requests.insert(id.to_owned());
  Ok(())
}

fn utf16_len(value: &str) -> usize {
  value.encode_utf16().count()
}

fn parse_request(request: &Value) -> KehtoResult<UploadRequest> {
  for (field, limit) in [
    ("rail", 128),
    ("mimeType", 256),
    ("filename", 256),
    ("caption", 4096),
  ] {
    if let Some(value) = request.get(field)
      && !value.as_str().is_some_and(|text| utf16_len(text) <= limit)
    {
      return Err(INVALID);
    }
  }
  if request
    .get("noTransform")
    .is_some_and(|value| !value.is_boolean())
    || !request["data"]
      .as_array()
      .is_some_and(|bytes| bytes.len() <= MAX_BYTES)
  {
    return Err(INVALID);
  }
  let bytes = Vec::<u8>::deserialize(&request["data"]).map_err(|_| INVALID)?;
  Ok(UploadRequest {
    data: bytes.into(),
    mime_type: request["mimeType"].as_str().unwrap_or_default().into(),
  })
}

fn upload_fields(result: &UploadResult, status: bool) -> Value {
  let mut payload = json!(result);
  let fields = payload.as_object_mut().expect("upload result is an object");
  fields.retain(|_, value| !value.is_null());
  if result.status != UploadStatus::Complete {
    fields.remove("fallbackUrls");
  }
  if !status {
    fields.remove("updatedAt");
  }
  payload
}

#[async_trait]
impl KehtoService for KehtoUploadService {
  async fn handle_message(
    &self,
    call: &ServiceCall,
    message: &Value,
  ) -> KehtoResult<Option<Value>> {
    let instance = call.instance.upgrade().ok_or(INSTANCE_DESTROYED)?;
    match call.operation.as_str() {
      "upload.info" => return Ok(Some(json!({"info":self.upload_info()}))),
      "upload.status" => {
        let id = field(message, "uploadId").map_err(|_| KehtoError::Invalid("invalid uploadId"))?;
        let status = instance
          .upload_status
          .lock()
          .get(id)
          .cloned()
          .ok_or(KehtoError::Invalid("unknown upload"))?;
        return Ok(Some(json!({"status":status})));
      }
      "upload.upload" => {}
      _ => return Ok(None),
    }
    let Some(id) = message["id"]
      .as_str()
      .filter(|id| !id.is_empty() && utf16_len(id) <= 256)
    else {
      return Ok(None);
    };
    reserve_request(&mut instance.upload_requests.lock(), id)?;
    let _registration = call.start("upload", id)?;
    let request = &message["request"];
    let upload = parse_request(request)?;
    let recipient = call.clone();
    let context = UploaderContext {
      upload_id: format!("{:032x}", rand::random::<u128>()),
      window_id: call.window_id.clone(),
      on_status: Some(Arc::new(move |status| {
        let payload = upload_fields(&status, true);
        instance
          .upload_status
          .lock()
          .insert(status.upload_id, payload.clone());
        recipient.send(&json!({"type":"upload.status.changed","status":payload}));
      })),
    };
    let result = if call.permissions.is_some() {
      let plan = self.plan_upload(upload.clone(), context).await?;
      let scope = json!({"rail":plan.rail,"origin":plan.destination.origin().ascii_serialization(),
        "endpointHash":hex::encode(Sha256::digest(plan.destination.as_str().as_bytes())),
        "contentHash":hex::encode(Sha256::digest(&upload.data)),"size":upload.data.len(),"mimeType":upload.mime_type,
        "filename":request["filename"].as_str().unwrap_or_default(),"signingPubkey":plan.signing_pubkey});
      call
        .authorize(&[plan.destination.to_string()], &[scope.to_string()])
        .await?;
      plan.execute(&call.signal).await
    } else {
      self.upload(&upload, &context).await
    };
    Ok(Some(json!({"result":upload_fields(&result, false)})))
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn window_upload_budget_retains_every_spent_request_and_bounds_the_status_table() {
    let mut requests = HashSet::new();
    for i in 0..4096 {
      reserve_request(&mut requests, &i.to_string()).unwrap();
    }
    assert_eq!(
      reserve_request(&mut requests, "0"),
      Err(KehtoError::Invalid("duplicate request id"))
    );
    assert_eq!(
      reserve_request(&mut requests, "next"),
      Err(KehtoError::Invalid("upload request limit reached"))
    );
    assert_eq!(requests.len(), 4096);
  }

  #[test]
  fn upload_metadata_limits_use_the_sdk_utf16_lengths_and_allow_empty_blobs() {
    let valid = json!({
      "rail":"blossom", "mimeType":"text/plain", "filename":"😀".repeat(128),
      "caption":"x".repeat(4096), "noTransform":false, "data":[]
    });
    let parsed = parse_request(&valid).unwrap();
    assert_eq!(parsed.mime_type, "text/plain");
    assert!(parsed.data.is_empty());
  }
}
