use super::*;
use crate::extra::test_http::{response, server};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct MemoryServer(Mutex<Option<MessageBlob>>);

#[async_trait]
impl MessageFileUploader for MemoryServer {
  async fn upload(
    &self,
    blob: MessageBlob,
    _: CancellationToken,
  ) -> Result<UploadedFile, MessageError> {
    *self.0.lock() = Some(blob);
    Ok(UploadedFile {
      url: "primary".into(),
      fallback: vec!["mirror".into()],
    })
  }
}

#[async_trait]
impl AttachmentFetcher for MemoryServer {
  async fn fetch(&self, url: &str) -> Result<AttachmentResponse, MessageError> {
    let bytes = match url {
      "primary" => vec![0; 4],
      "mirror" => self.0.lock().as_ref().unwrap().bytes.to_vec(),
      _ => vec![0; 1024],
    };
    Ok(AttachmentResponse {
      content_length: Some(bytes.len() as u64),
      body: futures_util::stream::iter([Ok(bytes)]).boxed(),
    })
  }
}

#[tokio::test]
async fn encrypted_attachments_upload_only_binary_ciphertext_and_retry_mirrors() {
  let storage = Arc::new(MemoryServer::default());
  let blob = MessageBlob::from(&DraftFile {
    name: "private.png".into(),
    mime_type: "image/png".into(),
    last_modified: 17,
    bytes: Arc::from([137, 80, 78, 71, 1, 2, 3, 4]),
  });
  let mut file = upload_encrypted_file(
    &blob,
    storage.as_ref(),
    UploadEncryptedFileOptions {
      dimensions: Some("1x1".into()),
      ..Default::default()
    },
  )
  .await
  .unwrap();
  assert_eq!(file.url.as_deref(), Some("primary"));
  assert_eq!(file.dimensions.as_deref(), Some("1x1"));
  assert!(file.decryption_key.is_some());
  let uploaded = storage.0.lock().clone().unwrap();
  assert_eq!(uploaded.mime_type, BINARY);
  assert_ne!(uploaded.bytes, blob.bytes);
  let mut opts = LoadAttachmentOptions {
    fetch: Some(storage.clone()),
    ..Default::default()
  };
  file.size = Some(blob.bytes.len() as u64);
  assert!(load_attachment(&file, opts.clone()).await.unwrap() == blob);
  file.url = Some("large".into());
  assert!(load_attachment(&file, opts.clone()).await.unwrap() == blob);
  for mime in [
    "text/html",
    "text/html; charset=utf-8",
    "IMAGE/SVG+XML",
    "application/xhtml+xml",
    "text/javascript",
  ] {
    file.mime_type = Some(mime.into());
    assert_eq!(
      load_attachment(&file, opts.clone())
        .await
        .unwrap()
        .mime_type,
      BINARY
    );
  }
  opts.allow_active_content = true;
  assert_eq!(
    load_attachment(&file, opts.clone())
      .await
      .unwrap()
      .mime_type,
    "text/javascript"
  );
  file.fallback.clear();
  file.url = Some("primary".into());
  assert_eq!(
    load_attachment(&file, opts).await.err(),
    Some(MessageError::AttachmentDecryption)
  );
  let file = upload_encrypted_file(
    &MessageBlob {
      mime_type: String::new(),
      ..blob
    },
    storage.as_ref(),
    Default::default(),
  )
  .await
  .unwrap();
  assert_eq!(file.mime_type.as_deref(), Some(BINARY));
}

struct Chunks(Arc<AtomicUsize>);
#[async_trait]
impl AttachmentFetcher for Chunks {
  async fn fetch(&self, url: &str) -> Result<AttachmentResponse, MessageError> {
    let count = self.0.clone();
    Ok(AttachmentResponse {
      content_length: (url == "header").then_some(64 * 1024),
      body: futures_util::stream::iter(0..64)
        .map(move |_| {
          count.fetch_add(1, Ordering::Relaxed);
          Ok(vec![0; 1024])
        })
        .boxed(),
    })
  }
}

#[tokio::test]
async fn attachment_limits_reject_declared_oversize_and_stop_reading_streamed_bodies() {
  for (url, declared, limit, reads) in [
    ("body", Some(10), 10, 1),
    ("body", None, 4096, 5),
    ("body", Some(1_000_000), 4096, 0),
    ("header", None, 4096, 0),
    ("body", Some(u64::MAX), 4096, 5),
  ] {
    let count = Arc::new(AtomicUsize::new(0));
    let file = FileMetadataFields {
      url: Some(url.into()),
      size: declared,
      ..Default::default()
    };
    let opts = LoadAttachmentOptions {
      max_size: Some(4096),
      fetch: Some(Arc::new(Chunks(count.clone()))),
      ..Default::default()
    };
    assert_eq!(
      load_attachment(&file, opts).await.err(),
      Some(MessageError::AttachmentLimit(limit))
    );
    assert_eq!(count.load(Ordering::Relaxed), reads);
  }
}

#[tokio::test]
async fn attachment_http_errors_and_missing_sources_are_reported() {
  let (base, task) = server(vec![
    response(404, b""),
    response(404, b""),
    response(200, b"media"),
    b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nbad".to_vec(),
  ])
  .await;
  let mut file = FileMetadataFields::default();
  assert_eq!(
    load_attachment(&file, Default::default()).await.err(),
    Some(MessageError::NoAttachmentUrl)
  );
  file.url = Some("not a URL".into());
  assert_eq!(
    load_attachment(&file, Default::default()).await.err(),
    Some(MessageError::AttachmentFetch)
  );
  file.url = Some(base.clone());
  assert_eq!(
    load_attachment(&file, Default::default()).await.err(),
    Some(MessageError::AttachmentStatus(404))
  );
  file.fallback.push(base);
  assert_eq!(
    &*load_attachment(&file, Default::default())
      .await
      .unwrap()
      .bytes,
    b"media"
  );
  file.fallback.clear();
  assert_eq!(
    load_attachment(&file, Default::default()).await.err(),
    Some(MessageError::AttachmentFetch)
  );
  assert_eq!(task.await.unwrap().len(), 4);
}

struct CancelUpload(bool);
#[async_trait]
impl MessageFileUploader for CancelUpload {
  async fn upload(
    &self,
    _: MessageBlob,
    signal: CancellationToken,
  ) -> Result<UploadedFile, MessageError> {
    if self.0 {
      signal.cancel();
      futures_util::future::pending().await
    }
    Err(MessageError::Rejected)
  }
}

#[tokio::test]
async fn attachment_cancellation_and_upload_failures_propagate() {
  let blob = MessageBlob {
    mime_type: BINARY.into(),
    bytes: Arc::from([0]),
  };
  let signal = CancellationToken::new();
  let options = UploadEncryptedFileOptions {
    signal: signal.clone(),
    ..Default::default()
  };
  assert_eq!(
    upload_encrypted_file(&blob, &CancelUpload(false), options.clone())
      .await
      .err(),
    Some(MessageError::Rejected)
  );
  for _ in 0..2 {
    assert_eq!(
      upload_encrypted_file(&blob, &CancelUpload(true), options.clone())
        .await
        .err(),
      Some(MessageError::Cancelled)
    );
  }
  let file = FileMetadataFields {
    url: Some("cancelled".into()),
    ..Default::default()
  };
  assert_eq!(
    load_attachment(
      &file,
      LoadAttachmentOptions {
        signal,
        ..Default::default()
      }
    )
    .await
    .err(),
    Some(MessageError::Cancelled)
  );
}

#[test]
fn message_blobs_pass_directly_to_both_file_cipher_operations() {
  let input = MessageBlob {
    bytes: Arc::from(&b"attachment"[..]),
    mime_type: "text/plain".into(),
  };
  let encrypted = encrypt_file(&input).unwrap();
  let metadata = FileMetadataFields {
    encryption_algorithm: Some(encrypted.algorithm.into()),
    decryption_key: Some(encrypted.key),
    decryption_nonce: Some(encrypted.nonce),
    sha256: Some(encrypted.sha256),
    original_sha256: Some(encrypted.original_sha256),
    ..Default::default()
  };
  let output = MessageBlob {
    bytes: encrypted.ciphertext.into(),
    mime_type: BINARY.into(),
  };
  assert_eq!(decrypt_file(&output, &metadata).unwrap(), input.as_ref());
}
