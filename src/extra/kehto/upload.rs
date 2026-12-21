use super::resource::blossom_endpoint;
use super::*;
use crate::common::helpers::{get_blossom_servers_from_list, normalize_blossom_server};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

#[derive(Clone, Debug, Default)]
pub struct UploadRequest {
  pub data: Arc<[u8]>,
  pub mime_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobDescriptor {
  pub url: String,
  pub sha256: String,
  pub size: u64,
  #[serde(rename = "type")]
  pub mime_type: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadStatus {
  Uploading,
  Complete,
  Cancelled,
  Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadResult {
  pub upload_id: String,
  pub rail: &'static str,
  pub ok: bool,
  pub status: UploadStatus,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub url: Option<String>,
  pub fallback_urls: Vec<String>,
  pub sha256: Option<String>,
  pub size: Option<u64>,
  pub mime_type: Option<String>,
  pub error: Option<String>,
  pub updated_at: u64,
}

#[derive(Clone, Default)]
pub struct UploaderContext {
  pub upload_id: String,
  pub window_id: String,
  pub on_status: Option<Arc<dyn Fn(UploadResult) + Send + Sync>>,
}

impl UploaderContext {
  fn report(&self, result: &mut UploadResult) {
    result.updated_at = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64;
    if let Some(callback) = &self.on_status {
      callback(result.clone());
    }
  }
}

#[derive(Clone)]
pub struct BlossomRequest {
  pub method: reqwest::Method,
  pub url: Url,
  pub headers: BTreeMap<String, String>,
  pub body: Arc<[u8]>,
}

pub struct BlossomResponse {
  pub status: u16,
  pub body: Vec<u8>,
}

pub type BlossomTransport =
  Arc<dyn Fn(BlossomRequest) -> BoxFuture<'static, KehtoResult<BlossomResponse>> + Send + Sync>;

async fn transmit(
  client: reqwest::Client,
  request: BlossomRequest,
) -> KehtoResult<BlossomResponse> {
  let mut builder = client.request(request.method, request.url);
  for (key, value) in request.headers {
    builder = builder.header(key, value);
  }
  let mut response = builder
    .body(request.body.to_vec())
    .send()
    .await
    .map_err(failed)?;
  let mut body = Vec::new();
  while let Some(chunk) = response.chunk().await.map_err(failed)? {
    if body.len().saturating_add(chunk.len()) > 65536 {
      return Err(KehtoError::Invalid("oversized Blossom response"));
    }
    body.extend_from_slice(&chunk);
  }
  Ok(BlossomResponse {
    status: response.status().as_u16(),
    body,
  })
}

async fn native_upload(request: BlossomRequest) -> KehtoResult<BlossomResponse> {
  if request.url.scheme() != "https"
    || !request.url.username().is_empty()
    || request.url.password().is_some()
  {
    return Err(KehtoError::Invalid("expected an HTTPS upload endpoint"));
  }
  let client = super::resource::server_client(&request.url, false)
    .await
    .map_err(failed)?;
  transmit(client, request).await
}

type Pending = Arc<Mutex<HashMap<String, ApprovalSignal>>>;
struct ActiveUpload {
  uploads: Pending,
  key: String,
}

impl Drop for ActiveUpload {
  fn drop(&mut self) {
    self.uploads.lock().remove(&self.key);
  }
}

#[derive(Clone)]
pub struct KehtoUploadService {
  ctx: KehtoContext,
  pub fallback_servers: Rx<Vec<String>>,
  pub transport: BlossomTransport,
  pending: Pending,
}

pub fn create_upload_options(ctx: &KehtoContext) -> KehtoUploadService {
  KehtoUploadService {
    ctx: ctx.clone(),
    fallback_servers: ctx.fallback_blossom_servers.clone(),
    transport: Arc::new(|request| Box::pin(native_upload(request))),
    pending: Default::default(),
  }
}
pub use create_upload_options as create_kehto_upload_service;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadDestination {
  pub rail: &'static str,
  pub destination: Url,
  pub signing_pubkey: String,
}

#[derive(Clone)]
pub struct UploadPlan {
  target: UploadDestination,
  service: KehtoUploadService,
  request: UploadRequest,
  context: UploaderContext,
}

impl std::ops::Deref for UploadPlan {
  type Target = UploadDestination;
  fn deref(&self) -> &Self::Target {
    &self.target
  }
}

impl UploadPlan {
  pub async fn execute(&self, approval: &ApprovalSignal) -> UploadResult {
    self
      .service
      .track(&self.request, &self.context, Some(&self.target), approval)
      .await
  }
}

impl KehtoUploadService {
  pub fn upload_info(&self) -> serde_json::Value {
    serde_json::json!({"rails":[{"rail":"blossom","enabled":true}]})
  }

  pub fn cancel(&self, upload_id: &str) {
    let signal = self.pending.lock().get(upload_id).cloned();
    if let Some(signal) = signal {
      signal.cancel();
    }
  }

  async fn select_servers(&self, owner: &str) -> KehtoResult<Vec<Url>> {
    let mut servers = self
      .ctx
      .lookup(10063, owner, None)
      .await
      .as_ref()
      .map(get_blossom_servers_from_list)
      .unwrap_or_default();
    if servers.is_empty() {
      servers = first(self.fallback_servers.clone(), self.ctx.timeout)
        .await?
        .iter()
        .filter_map(|s| normalize_blossom_server(s).ok())
        .collect();
    }
    if servers.is_empty() {
      return Err(KehtoError::Invalid("No Blossom servers configured"));
    }
    Ok(servers)
  }

  pub async fn plan_upload(
    &self,
    request: UploadRequest,
    context: UploaderContext,
  ) -> KehtoResult<UploadPlan> {
    let owner = self
      .ctx
      .current()
      .await?
      .ok_or(KehtoError::NoSigner)?
      .pubkey;
    let servers = self.select_servers(&owner).await?;
    let target = UploadDestination {
      signing_pubkey: owner,
      rail: "blossom",
      destination: blossom_endpoint(&servers[0], "/upload"),
    };
    Ok(UploadPlan {
      target,
      request,
      context,
      service: self.clone(),
    })
  }

  pub async fn upload(&self, request: &UploadRequest, context: &UploaderContext) -> UploadResult {
    self
      .track(request, context, None, &ApprovalSignal::new())
      .await
  }

  async fn track(
    &self,
    request: &UploadRequest,
    context: &UploaderContext,
    plan: Option<&UploadDestination>,
    approval: &ApprovalSignal,
  ) -> UploadResult {
    let mut result = UploadResult {
      upload_id: context.upload_id.clone(),
      rail: "blossom",
      ok: true,
      status: UploadStatus::Uploading,
      url: None,
      fallback_urls: vec![],
      sha256: None,
      size: None,
      mime_type: None,
      error: None,
      updated_at: 0,
    };
    let signal = approval.child_token();
    let registration = {
      let mut uploads = self.pending.lock();
      if uploads.len() >= self.ctx.capacity.get() || uploads.contains_key(&context.upload_id) {
        None
      } else {
        uploads.insert(context.upload_id.clone(), signal.clone());
        Some(ActiveUpload {
          uploads: self.pending.clone(),
          key: context.upload_id.clone(),
        })
      }
    };
    let attempt = if registration.is_some() {
      context.report(&mut result);
      approved(&signal, self.send(request, context, plan, &signal)).await
    } else {
      Err(KehtoError::Saturated)
    };
    match attempt {
      Ok((primary, mirrors)) if !signal.is_cancelled() => {
        result.url = Some(primary.url);
        result.fallback_urls = mirrors;
        result.sha256 = Some(primary.sha256);
        result.size = Some(primary.size);
        result.mime_type = Some(
          primary
            .mime_type
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| request.mime_type.clone()),
        );
        result.status = UploadStatus::Complete;
      }
      outcome => {
        result.ok = false;
        result.status = if signal.is_cancelled() {
          UploadStatus::Cancelled
        } else {
          UploadStatus::Failed
        };
        result.error = Some(outcome.err().unwrap_or(KehtoError::Revoked).to_string());
      }
    }
    context.report(&mut result);
    result
  }

  async fn send(
    &self,
    request: &UploadRequest,
    context: &UploaderContext,
    plan: Option<&UploadDestination>,
    signal: &ApprovalSignal,
  ) -> KehtoResult<(BlobDescriptor, Vec<String>)> {
    let account = self.ctx.current().await?.ok_or(KehtoError::NoSigner)?;
    let servers = if let Some(plan) = plan {
      if plan.signing_pubkey != account.pubkey {
        return Err(KehtoError::IdentityChanged);
      }
      vec![plan.destination.clone()]
    } else {
      self.select_servers(&account.pubkey).await?
    };
    let mut session = UploadSession {
      service: self,
      request,
      account,
      signal,
      window_id: &context.window_id,
      hash: hex::encode(Sha256::digest(&request.data)),
      auth: None,
    };
    let mut primary: Option<BlobDescriptor> = None;
    let mut mirrors = Vec::new();
    for server in servers {
      let result = session
        .upload_to(&server, primary.as_ref(), plan.is_none())
        .await;
      if signal.is_cancelled() {
        return Err(KehtoError::Revoked);
      }
      match result {
        Ok(descriptor) if primary.is_none() => primary = Some(descriptor),
        Ok(descriptor) => mirrors.push(descriptor.url),
        Err(error) if plan.is_some() => return Err(error),
        Err(_) => {}
      }
    }
    Ok((
      primary.ok_or(KehtoError::Invalid("No Blossom server accepted the upload"))?,
      mirrors,
    ))
  }
}

struct UploadSession<'a> {
  service: &'a KehtoUploadService,
  account: KehtoAccount,
  request: &'a UploadRequest,
  window_id: &'a str,
  signal: &'a ApprovalSignal,
  hash: String,
  auth: Option<String>,
}

impl UploadSession<'_> {
  async fn authorize(&mut self) -> KehtoResult<String> {
    if let Some(auth) = &self.auth {
      return Ok(auth.clone());
    }
    let created_at = helpers::unix_now();
    let template = EventTemplate {
      kind: 24242,
      created_at,
      content: "Upload Blob".into(),
      tags: vec![
        vec!["t".into(), "upload".into()],
        vec!["expiration".into(), (created_at + 3600).to_string()],
        vec!["x".into(), self.hash.clone()],
      ],
    };
    let plan = ApprovedActionPlan {
      window_id: Some(self.window_id.to_owned()),
      signal: self.signal.clone(),
      relays: None,
    };
    let event = self
      .service
      .ctx
      .sign_action(&self.account, template, &plan)
      .await?;
    let auth = format!(
      "Nostr {}",
      URL_SAFE_NO_PAD.encode(serde_json::to_vec(&event).expect("an event is JSON"))
    );
    self.auth = Some(auth.clone());
    Ok(auth)
  }

  async fn request(&self, request: BlossomRequest) -> KehtoResult<BlossomResponse> {
    if self.signal.is_cancelled() {
      return Err(KehtoError::Revoked);
    }
    (self.service.transport)(request).await
  }

  async fn upload_to(
    &mut self,
    server: &Url,
    primary: Option<&BlobDescriptor>,
    multiserver: bool,
  ) -> KehtoResult<BlobDescriptor> {
    let hash_url = blossom_endpoint(server, &self.hash);
    let existing = multiserver
      && self
        .request(BlossomRequest {
          method: reqwest::Method::HEAD,
          url: hash_url.clone(),
          headers: Default::default(),
          body: Default::default(),
        })
        .await
        .is_ok_and(|r| (200..300).contains(&r.status));
    if primary.is_some() || existing {
      let source = primary.map(|p| p.url.as_str()).unwrap_or(hash_url.as_str());
      let mirrored = self.transfer(server, Some(source)).await;
      if mirrored.is_ok() || existing {
        return mirrored;
      }
    }
    self.transfer(server, None).await
  }

  async fn transfer(&mut self, server: &Url, source: Option<&str>) -> KehtoResult<BlobDescriptor> {
    let url = blossom_endpoint(
      server,
      if source.is_some() {
        "/mirror"
      } else {
        "/upload"
      },
    );
    let mut headers = BTreeMap::from([
      ("X-SHA-256".into(), self.hash.clone()),
      (
        "X-Content-Length".into(),
        self.request.data.len().to_string(),
      ),
    ]);
    if !self.request.mime_type.is_empty() {
      headers.insert("X-Content-Type".into(), self.request.mime_type.clone());
    }
    let payload;
    if let Some(source) = source {
      payload = serde_json::to_vec(&serde_json::json!({"url":source}))
        .expect("URL is JSON")
        .into();
      headers.insert("Content-Type".into(), "application/json".into());
    } else {
      let response = self
        .request(BlossomRequest {
          url: url.clone(),
          method: reqwest::Method::HEAD,
          headers: headers.clone(),
          body: Default::default(),
        })
        .await?;
      headers.remove("X-Content-Length");
      headers.remove("X-Content-Type");
      if !self.request.mime_type.is_empty() {
        headers.insert("Content-Type".into(), self.request.mime_type.clone());
      }
      match response.status {
        401 => {
          headers.insert("Authorization".into(), self.authorize().await?);
        }
        200..=299 | 404 => {}
        _ => return Err(KehtoError::Invalid("Blossom preflight failed")),
      }
      payload = self.request.data.clone();
    }
    let mut request = BlossomRequest {
      url,
      method: reqwest::Method::PUT,
      headers,
      body: payload,
    };
    let mut response = self.request(request.clone()).await?;
    if response.status == 401 && !request.headers.contains_key("Authorization") {
      request
        .headers
        .insert("Authorization".into(), self.authorize().await?);
      response = self.request(request).await?;
    }
    if !(200..300).contains(&response.status) {
      return Err(KehtoError::Invalid("Blossom upload failed"));
    }
    let descriptor: BlobDescriptor = serde_json::from_slice(&response.body).map_err(failed)?;
    if descriptor.sha256 != self.hash || descriptor.size != self.request.data.len() as u64 {
      return Err(KehtoError::Invalid("Blossom descriptor mismatch"));
    }
    Ok(descriptor)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
  };

  async fn loopback(body: Vec<u8>, truncated: bool) -> KehtoResult<BlossomResponse> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/upload", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
      let (mut client, _) = listener.accept().await.unwrap();
      let mut headers = [0; 1024];
      assert!(client.read(&mut headers).await.unwrap() > 0);
      assert!(headers.starts_with(b"PUT /upload"));
      let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len() + usize::from(truncated)
      );
      client.write_all(head.as_bytes()).await.unwrap();
      client.write_all(&body).await.unwrap();
    });
    let client = super::super::resource::server_client(&url, true)
      .await
      .unwrap();
    let request = BlossomRequest {
      method: reqwest::Method::PUT,
      url,
      headers: BTreeMap::from([("X-SHA-256".into(), "test".into())]),
      body: Arc::from(&b"data"[..]),
    };
    let result = transmit(client, request).await;
    server.await.unwrap();
    result
  }

  #[tokio::test]
  async fn kehto_native_upload_rejects_private_endpoints_and_bounds_descriptor_bytes() {
    assert_eq!(loopback(b"{}".to_vec(), false).await.unwrap().body, b"{}");
    assert!(loopback(b"{".to_vec(), true).await.is_err());
    assert!(matches!(
      loopback(vec![b'x'; 65537], false).await,
      Err(KehtoError::Invalid("oversized Blossom response"))
    ));
    // reqwest rejects this header while building the request, before any I/O.
    let malformed = BlossomRequest {
      method: reqwest::Method::HEAD,
      url: "https://192.0.2.1:0/upload".parse().unwrap(),
      headers: BTreeMap::from([("Invalid\nname".into(), "value".into())]),
      body: Default::default(),
    };
    assert!(
      native_upload(malformed)
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("builder")
    );
    for url in ["http://localhost/upload", "https://127.0.0.1/upload"] {
      let request = BlossomRequest {
        url: url.parse().unwrap(),
        method: reqwest::Method::HEAD,
        headers: Default::default(),
        body: Default::default(),
      };
      assert!(
        (create_upload_options(&super::super::tests::fixture().0).transport)(request)
          .await
          .is_err()
      );
    }
  }
}
