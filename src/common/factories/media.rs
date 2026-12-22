use super::*;
use crate::factory::{MetaTagOptions, TextContentOptions, operations::set_short_text_content};
use op::{code_snippet as snippet, file_metadata as file, media_attachment, picture_post};
pub use snippet::License;

pub type CodeSnippetFactory = EventFactory<Kind<1337>>;
pub type PicturePostFactory = EventFactory<Kind<20>>;
pub type FileMetadataFactory = EventFactory<Kind<1063>>;

#[derive(Clone, Debug, Default)]
pub struct CodeSnippetOptions {
  pub language: Option<String>,
  pub name: Option<String>,
  pub extension: Option<String>,
  pub description: Option<String>,
  pub runtime: Option<String>,
  pub license: Option<License>,
  pub repo: Option<String>,
  pub dependencies: Vec<String>,
  pub meta: MetaTagOptions,
}

impl CodeSnippetFactory {
  pub fn create(code: &str, options: CodeSnippetOptions) -> Self {
    let mut factory = Self::blank().code(code);
    if let Some(value) = options.language.filter(|s| !s.is_empty()) {
      factory = factory.language(value);
    }
    if let Some(value) = options.name.filter(|s| !s.is_empty()) {
      factory = factory.name(value);
    }
    if let Some(value) = options.extension.filter(|s| !s.is_empty()) {
      factory = factory.extension(value);
    }
    if let Some(value) = options.description.filter(|s| !s.is_empty()) {
      factory = factory.description(value);
    }
    if let Some(value) = options.runtime.filter(|s| !s.is_empty()) {
      factory = factory.runtime(value);
    }
    if let Some(value) = options
      .license
      .filter(|license| !matches!(license,License::One(s) if s.is_empty()))
    {
      factory = factory.license(value);
    }
    if let Some(value) = options.repo.filter(|s| !s.is_empty()) {
      factory = factory.repo(value, None);
    }
    factory
      .dependencies(options.dependencies)
      .meta(options.meta)
  }
  strings!(code=>snippet::set_code_snippet_content,language=>snippet::set_code_snippet_language,
    name=>snippet::set_code_snippet_name,extension=>snippet::set_code_snippet_extension,
    description=>snippet::set_code_snippet_description,runtime=>snippet::set_code_snippet_runtime,
    add_license=>snippet::add_code_snippet_license,remove_license=>snippet::remove_code_snippet_license,
    add_dependency=>snippet::add_code_snippet_dependency,remove_dependency=>snippet::remove_code_snippet_dependency);
  pub fn license(self, value: impl Into<License>) -> Self {
    let value = value.into();
    self.transform(move |draft| snippet::set_code_snippet_license(draft, &value))
  }
  pub fn repo(self, value: impl Into<String>, hint: Option<String>) -> Self {
    let value = value.into();
    self.transform(move |draft| snippet::set_code_snippet_repo(draft, &value, hint.as_deref()))
  }
  pub fn dependencies(self, values: Vec<String>) -> Self {
    self.transform(move |draft| snippet::set_code_snippet_dependencies(draft, &values))
  }
  hashtag_methods!();
}

impl PicturePostFactory {
  pub fn create(
    attachments: impl Into<Values<FileMetadataFields>>,
    caption: Option<&str>,
    options: TextContentOptions,
  ) -> Self {
    let factory = Self::blank().attachments(attachments.into().0);
    if let Some(text) = caption.filter(|s| !s.is_empty()) {
      factory.caption(text, options)
    } else {
      factory
    }
  }
  pub fn attachments(self, attachments: Vec<FileMetadataFields>) -> Self {
    self.transform(move |draft| media_attachment::add_media_attachments(draft, &attachments))
  }
  pub fn image_metadata(self, pictures: Vec<FileMetadataFields>) -> Self {
    self.transform(move |draft| picture_post::set_image_metadata(draft, &pictures))
  }
  pub fn caption(self, text: impl Into<String>, options: TextContentOptions) -> Self {
    let text = text.into();
    self.transform(move |draft| set_short_text_content(draft, &text, &options))
  }
  hashtag_methods!();
}

#[derive(Clone, Copy)]
pub struct FileUpload<'a> {
  pub name: &'a str,
  pub mime_type: &'a str,
  pub bytes: &'a [u8],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMetadataUploadResult {
  pub url: String,
  pub sha256: String,
  pub size: Option<u64>,
  pub mime_type: Option<String>,
}

pub trait FileMetadataUploader<'a, Response>: FnOnce(FileUpload<'a>) -> Response {
  type Upload: Future<Output = Outcome<FileMetadataUploadResult>>;

  fn upload(self, file: FileUpload<'a>) -> Self::Upload;
}

impl<'a, F> FileMetadataUploader<'a, FileMetadataUploadResult> for F
where
  F: FnOnce(FileUpload<'a>) -> FileMetadataUploadResult,
{
  type Upload = std::future::Ready<Outcome<FileMetadataUploadResult>>;

  fn upload(self, file: FileUpload<'a>) -> Self::Upload {
    std::future::ready(Ok(self(file)))
  }
}

impl<'a, F, Fut> FileMetadataUploader<'a, Fut> for F
where
  F: FnOnce(FileUpload<'a>) -> Fut,
  Fut: Future<Output = Outcome<FileMetadataUploadResult>>,
{
  type Upload = Fut;

  fn upload(self, file: FileUpload<'a>) -> Self::Upload {
    self(file)
  }
}

impl FileMetadataFactory {
  pub fn create(metadata: impl Into<Option<FileMetadataFields>>) -> Self {
    if let Some(fields) = metadata.into() {
      Self::blank().metadata(fields)
    } else {
      Self::blank()
    }
  }
  pub async fn from_upload<'a, Response>(
    file: FileUpload<'a>,
    uploader: impl FileMetadataUploader<'a, Response>,
  ) -> Outcome<EventTemplate> {
    let upload = uploader.upload(file).await?;
    Self::create(FileMetadataFields {
      url: Some(upload.url),
      sha256: Some(upload.sha256),
      size: Some(upload.size.unwrap_or(file.bytes.len() as u64)),
      mime_type: Some(
        upload
          .mime_type
          .unwrap_or_else(|| file.mime_type.to_owned()),
      )
      .filter(|s| !s.is_empty()),
      ..Default::default()
    })
    .await
  }
  pub fn metadata(self, fields: FileMetadataFields) -> Self {
    self.transform(move |draft| file::set_file_metadata(draft, &fields))
  }
  optional_strings!(url=>file::set_file_url,r#type=>file::set_file_type,
    sha256=>file::set_file_sha256,original_sha256=>file::set_original_file_sha256,
    dimensions=>file::set_file_dimensions,magnet=>file::set_file_magnet,infohash=>file::set_file_infohash,
    thumbnail=>file::set_file_thumbnail,image=>file::set_file_image,summary=>file::set_file_summary,
    blurhash=>file::set_file_blurhash);
  pub fn size(self, value: impl Into<Option<u64>>) -> Self {
    let value = value.into();
    self.transform(move |draft| file::set_file_size(draft, value))
  }
  pub fn add_fallback_url(self, url: impl Into<String>, replace: bool) -> Self {
    let url = url.into();
    self.transform(move |draft| file::add_fallback_url(draft, &url, replace))
  }
  strings!(remove_fallback_url=>file::remove_fallback_url);
  resets!(clear_fallback_urls=>file::clear_fallback_urls);
  pub fn fallback_urls(self, urls: Vec<String>) -> Self {
    self.transform(move |draft| file::set_fallback_urls(draft, &urls))
  }
}
