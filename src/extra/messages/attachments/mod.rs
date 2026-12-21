use super::{DraftFile, MessageError};
use crate::common::helpers::{FileMetadataFields, decrypt_file, encrypt_file, is_encrypted_file};
use async_trait::async_trait;
use futures_util::stream::{BoxStream, StreamExt};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub const DEFAULT_MAX_ATTACHMENT_SIZE: u64 = 100 * 1024 * 1024;
const BINARY: &str = "application/octet-stream";
const GCM_TAG_SIZE: u64 = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedFile {
  pub url: String,
  pub fallback: Vec<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct MessageBlob {
  pub bytes: Arc<[u8]>,
  pub mime_type: String,
}

impl AsRef<[u8]> for MessageBlob {
  fn as_ref(&self) -> &[u8] {
    &self.bytes
  }
}

impl From<&DraftFile> for MessageBlob {
  fn from(file: &DraftFile) -> Self {
    Self {
      bytes: file.bytes.clone(),
      mime_type: file.mime_type.clone(),
    }
  }
}

#[async_trait]
pub trait MessageFileUploader: Send + Sync + 'static {
  async fn upload(
    &self,
    blob: MessageBlob,
    signal: CancellationToken,
  ) -> Result<UploadedFile, MessageError>;
}

#[derive(Clone, Default)]
pub struct UploadEncryptedFileOptions {
  pub signal: CancellationToken,
  pub dimensions: Option<String>,
  pub alt: Option<String>,
  pub blurhash: Option<String>,
}

pub async fn upload_encrypted_file(
  file: &MessageBlob,
  upload: &dyn MessageFileUploader,
  options: UploadEncryptedFileOptions,
) -> Result<FileMetadataFields, MessageError> {
  let encrypted = if options.signal.is_cancelled() {
    Err(MessageError::Cancelled)
  } else {
    encrypt_file(file).or(Err(MessageError::AttachmentEncryption))
  }?;
  let blob = MessageBlob {
    bytes: encrypted.ciphertext.into(),
    mime_type: BINARY.into(),
  };
  let uploaded = tokio::select! {
    biased;
    _=options.signal.cancelled()=>return Err(MessageError::Cancelled),
    result=upload.upload(blob,options.signal.clone())=>result?,
  };
  Ok(FileMetadataFields {
    url: Some(uploaded.url),
    fallback: uploaded.fallback,
    mime_type: Some(if file.mime_type.is_empty() {
      BINARY.into()
    } else {
      file.mime_type.clone()
    }),
    dimensions: options.dimensions,
    alt: options.alt,
    blurhash: options.blurhash,
    size: Some(encrypted.size),
    sha256: Some(encrypted.sha256),
    original_sha256: Some(encrypted.original_sha256),
    encryption_algorithm: Some(encrypted.algorithm.into()),
    decryption_key: Some(encrypted.key),
    decryption_nonce: Some(encrypted.nonce),
    ..Default::default()
  })
}

pub struct AttachmentResponse {
  pub content_length: Option<u64>,
  pub body: BoxStream<'static, Result<Vec<u8>, MessageError>>,
}

#[async_trait]
pub trait AttachmentFetcher: Send + Sync + 'static {
  async fn fetch(&self, url: &str) -> Result<AttachmentResponse, MessageError>;
}

#[async_trait]
impl AttachmentFetcher for reqwest::Client {
  async fn fetch(&self, url: &str) -> Result<AttachmentResponse, MessageError> {
    let response = self
      .get(url)
      .send()
      .await
      .or(Err(MessageError::AttachmentFetch))?;
    if !response.status().is_success() {
      return Err(MessageError::AttachmentStatus(response.status().as_u16()));
    }
    Ok(AttachmentResponse {
      content_length: response.content_length(),
      body: response
        .bytes_stream()
        .map(|bytes| {
          bytes
            .map(|chunk| chunk.to_vec())
            .or(Err(MessageError::AttachmentFetch))
        })
        .boxed(),
    })
  }
}

#[derive(Clone, Default)]
pub struct LoadAttachmentOptions {
  pub signal: CancellationToken,
  pub fetch: Option<Arc<dyn AttachmentFetcher>>,
  pub max_size: Option<u64>,
  pub allow_active_content: bool,
}

fn blob_type(mime_type: &str, allow: bool) -> &str {
  let essence = mime_type
    .split(';')
    .next()
    .unwrap_or_default()
    .trim()
    .to_ascii_lowercase();
  if !allow
    && matches!(
      essence.as_str(),
      "text/html"
        | "application/xhtml+xml"
        | "image/svg+xml"
        | "text/xml"
        | "application/xml"
        | "text/javascript"
        | "application/javascript"
        | "application/ecmascript"
        | "text/ecmascript"
    )
  {
    BINARY
  } else {
    mime_type
  }
}

async fn download(
  url: &str,
  file: &FileMetadataFields,
  fetch: &dyn AttachmentFetcher,
  limit: u64,
) -> Result<Vec<u8>, MessageError> {
  let mut response = fetch.fetch(url).await?;
  if response.content_length.is_some_and(|size| size > limit) {
    return Err(MessageError::AttachmentLimit(limit));
  }
  let mut data = Vec::new();
  while let Some(chunk) = response.body.next().await {
    let chunk = chunk?;
    if chunk.len() as u64 > limit - data.len() as u64 {
      return Err(MessageError::AttachmentLimit(limit));
    }
    data.extend_from_slice(&chunk);
  }
  if is_encrypted_file(file) {
    decrypt_file(&data, file).or(Err(MessageError::AttachmentDecryption))
  } else {
    Ok(data)
  }
}

pub async fn load_attachment(
  file: &FileMetadataFields,
  options: LoadAttachmentOptions,
) -> Result<MessageBlob, MessageError> {
  let mut sources = file
    .url
    .iter()
    .chain(&file.fallback)
    .filter(|url| !url.is_empty())
    .peekable();
  if sources.peek().is_none() {
    return Err(MessageError::NoAttachmentUrl);
  }
  let max = options.max_size.unwrap_or(DEFAULT_MAX_ATTACHMENT_SIZE);
  let mut limit = max;
  if let Some(size) = file.size.filter(|size| *size < 1 << 53) {
    if size > max {
      return Err(MessageError::AttachmentLimit(max));
    }
    let tag = if is_encrypted_file(file) {
      GCM_TAG_SIZE
    } else {
      0
    };
    limit = max.min(size + tag);
  }
  let fetch = options
    .fetch
    .unwrap_or_else(|| Arc::new(reqwest::Client::new()));
  let mut last = MessageError::AttachmentFetch;
  for url in sources {
    let result = tokio::select! {
      biased;
      _=options.signal.cancelled()=>return Err(MessageError::Cancelled),
      result=download(url,file,&*fetch,limit)=>result,
    };
    match result {
      Ok(bytes) => {
        return Ok(MessageBlob {
          bytes: bytes.into(),
          mime_type: blob_type(
            file.mime_type.as_deref().unwrap_or_default(),
            options.allow_active_content,
          )
          .into(),
        });
      }
      Err(error) => last = error,
    }
  }
  Err(last)
}

#[cfg(test)]
mod tests;
