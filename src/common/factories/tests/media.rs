use super::*;
use op::file_metadata as file;

#[tokio::test]
async fn file_metadata_fields_update_in_place_and_support_clearing() {
  let factory = FileMetadataFactory::create(None)
    .url("https://cdn/file")
    .r#type("image/png")
    .sha256("hash")
    .original_sha256("original")
    .size(1234)
    .dimensions("640x480")
    .magnet("magnet:?xt=a")
    .infohash("id")
    .thumbnail("thumb")
    .image("preview")
    .summary("Summary")
    .alt("Accessible")
    .blurhash("blur")
    .add_fallback_url("one", true)
    .add_fallback_url("one", true)
    .add_fallback_url("two", false);
  let mut draft = factory.clone().await.unwrap();
  assert_eq!(draft.kind, 1063);
  assert_eq!(
    draft.tags,
    tags![
      ["url", "https://cdn/file"],
      ["m", "image/png"],
      ["x", "hash"],
      ["ox", "original"],
      ["size", 1234],
      ["dim", "640x480"],
      ["magnet", "magnet:?xt=a"],
      ["i", "id"],
      ["thumb", "thumb"],
      ["image", "preview"],
      ["summary", "Summary"],
      ["alt", "Accessible"],
      ["blurhash", "blur"],
      ["fallback", "one"],
      ["fallback", "two"]
    ]
  );
  file::set_file_alt(&mut draft, Some("Updated"));
  assert_eq!(draft.tags[11], ["alt", "Updated"]);
  file::set_file_alt(&mut draft, None);
  assert_eq!(draft.tags[11], ["blurhash", "blur"]);
  let cleared = factory
    .url(None)
    .r#type(None)
    .sha256(None)
    .original_sha256(None)
    .size(None)
    .dimensions(None)
    .magnet(None)
    .infohash(None)
    .thumbnail(None)
    .image(None)
    .summary(None)
    .alt(None)
    .blurhash(None)
    .remove_fallback_url("one");
  assert_eq!(
    cleared.clone().await.unwrap().tags,
    tags![["fallback", "two"]]
  );
  assert_eq!(
    cleared
      .clone()
      .fallback_urls(vec!["three".into(), "three".into()])
      .await
      .unwrap()
      .tags,
    tags![["fallback", "three"], ["fallback", "three"]]
  );
  assert!(cleared.clear_fallback_urls().await.unwrap().tags.is_empty());
}

fn image() -> FileMetadataFields {
  FileMetadataFields {
    url: Some("https://example.com/file.png".into()),
    mime_type: Some("image/png".into()),
    sha256: Some("a".repeat(64)),
    ..Default::default()
  }
}

#[tokio::test]
async fn bulk_file_metadata_keeps_unrelated_fields_and_replaces_supplied_fallbacks() {
  let metadata = FileMetadataFields {
    summary: Some("New".into()),
    size: Some(0),
    fallback: vec!["new".into()],
    ..image()
  };
  let draft = FileMetadataFactory::create(None)
    .summary("Old")
    .add_fallback_url("old", true)
    .metadata(metadata)
    .metadata(FileMetadataFields {
      alt: Some("alt".into()),
      ..Default::default()
    })
    .await
    .unwrap();
  assert_eq!(
    draft.tags,
    tags![
      ["summary", "New"],
      ["url", "https://example.com/file.png"],
      ["m", "image/png"],
      ["x", "a".repeat(64)],
      ["size", 0],
      ["fallback", "new"],
      ["alt", "alt"]
    ]
  );
  let created = FileMetadataFactory::create(Some(image())).await.unwrap();
  assert_eq!(created.tags, draft.tags[1..4]);
}

#[tokio::test]
async fn metadata_upload_prefers_returned_size_and_type_and_propagates_errors() {
  let input = FileUpload {
    name: "hello.txt",
    mime_type: "text/plain",
    bytes: b"hello world",
  };
  async fn upload(file: FileUpload<'_>) -> Outcome<FileMetadataUploadResult> {
    if file.bytes.is_empty() {
      return Err(FactoryError::Invalid("empty input"));
    }
    assert_eq!(file.bytes, b"hello world");
    Ok(FileMetadataUploadResult {
      url: format!("https://example.com/{}", file.name),
      sha256: "hash".into(),
      size: None,
      mime_type: None,
    })
  }
  let uploaded = FileMetadataFactory::from_upload(input, upload)
    .await
    .unwrap();
  assert_eq!(
    uploaded.tags,
    tags![
      ["url", "https://example.com/hello.txt"],
      ["m", "text/plain"],
      ["x", "hash"],
      ["size", 11]
    ]
  );
  let override_fields = FileMetadataFactory::from_upload(input, |_| FileMetadataUploadResult {
    url: "other".into(),
    sha256: "other".into(),
    size: Some(999),
    mime_type: Some("application/octet-stream".into()),
  })
  .await
  .unwrap();
  assert_eq!(
    override_fields.tags,
    tags![
      ["url", "other"],
      ["m", "application/octet-stream"],
      ["x", "other"],
      ["size", 999]
    ]
  );
  assert!(
    FileMetadataFactory::from_upload(
      FileUpload {
        bytes: b"",
        ..input
      },
      upload
    )
    .await
    .is_err()
  );
}

#[tokio::test]
async fn picture_posts_keep_image_attachments_and_deduplicate_separate_hashes() {
  let draft = PicturePostFactory::create(
    image(),
    Some("summer :apple:"),
    TextContentOptions {
      emojis: vec![emoji()],
      ..Default::default()
    },
  )
  .image_metadata(vec![image(), image(), Default::default()])
  .add_hashtag("Summer")
  .hashtags(vec!["#Fun".into()])
  .await
  .unwrap();
  assert_eq!(draft.kind, 20);
  assert_eq!(draft.content, "summer :apple:");
  assert_eq!(
    draft.tags,
    tags![
      [
        "imeta",
        "url https://example.com/file.png",
        "m image/png",
        format!("x {}", "a".repeat(64))
      ],
      ["emoji", "apple", "https://cdn/a.png"],
      ["x", "a".repeat(64)],
      ["m", "image/png"],
      ["t", "summer"],
      ["t", "#fun"]
    ]
  );
  let empty = PicturePostFactory::create(image(), None, Default::default())
    .await
    .unwrap();
  assert_eq!(empty.tags, draft.tags[..1]);
}

#[tokio::test]
async fn code_snippet_preserves_source_and_selects_single_or_multiple_licenses() {
  let options = CodeSnippetOptions {
    language: Some("rust".into()),
    name: Some("demo".into()),
    extension: Some("rs".into()),
    description: Some("sample".into()),
    runtime: Some("native".into()),
    license: Some("MIT".into()),
    repo: Some("example".into()),
    dependencies: vec!["a".into()],
    meta: crate::factory::MetaTagOptions {
      alt: Some("Snippet".into()),
      ..Default::default()
    },
  };
  let factory = CodeSnippetFactory::create("fn main() {}", options);
  let draft = factory.clone().await.unwrap();
  assert_eq!(draft.kind, 1337);
  assert_eq!(draft.content, "fn main() {}");
  assert_eq!(
    draft.tags,
    tags![
      ["l", "rust"],
      ["name", "demo"],
      ["extension", "rs"],
      ["description", "sample"],
      ["runtime", "native"],
      ["license", "MIT"],
      ["repo", "example"],
      ["dep", "a"],
      ["alt", "Snippet"]
    ]
  );
  let edited = factory
    .license(vec!["BSD".into(), "MIT".into()])
    .license(String::from("ISC"))
    .remove_license("MIT")
    .add_license("MIT")
    .repo("new", Some("relay".into()))
    .add_dependency("b")
    .remove_dependency("a")
    .add_hashtag("Rust")
    .hashtags(vec!["#Example".into()])
    .await
    .unwrap();
  assert_eq!(
    edited.tags[5..],
    tags![
      ["repo", "new", "relay"],
      ["alt", "Snippet"],
      ["license", "ISC"],
      ["license", "MIT"],
      ["dep", "b"],
      ["t", "rust"],
      ["t", "#example"]
    ]
  );
  let empty = CodeSnippetFactory::create("#no automatic tags", Default::default())
    .await
    .unwrap();
  assert!(empty.tags.is_empty());
  for (license, expected) in [
    ("".into(), vec![]),
    (
      License::from(vec!["MIT".into(), "ISC".into()]),
      tags![["license", "MIT"], ["license", "ISC"]],
    ),
  ] {
    let draft = CodeSnippetFactory::create(
      "source",
      CodeSnippetOptions {
        license: Some(license),
        ..Default::default()
      },
    )
    .await
    .unwrap();
    assert_eq!(draft.tags, expected);
  }
}
