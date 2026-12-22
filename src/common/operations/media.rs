use super::*;
use common::FileMetadataFields;

pub mod code_snippet {
  use super::*;

  #[derive(Clone, Debug, PartialEq, Eq)]
  pub enum License {
    One(String),
    Multiple(Vec<String>),
  }
  impl From<&str> for License {
    fn from(value: &str) -> Self {
      Self::One(value.to_owned())
    }
  }
  impl From<String> for License {
    fn from(value: String) -> Self {
      Self::One(value)
    }
  }
  impl From<Vec<String>> for License {
    fn from(value: Vec<String>) -> Self {
      Self::Multiple(value)
    }
  }

  pub fn set_code_snippet_content(draft: &mut Draft, code: &str) {
    draft.content = code.into();
  }
  setters!(set_code_snippet_language:&str=>"l",set_code_snippet_name:&str=>"name",
    set_code_snippet_extension:&str=>"extension",set_code_snippet_description:&str=>"description",
    set_code_snippet_runtime:&str=>"runtime");
  pub fn add_code_snippet_license(draft: &mut Draft, license: &str) {
    draft.tags.push(pair("license", license));
  }
  pub fn remove_code_snippet_license(draft: &mut Draft, license: &str) {
    remove(&mut draft.tags, "license", license);
  }
  pub fn set_code_snippet_license(draft: &mut Draft, license: &License) {
    match license {
      License::One(value) => set(draft, "license", value),
      License::Multiple(values) => replace_pairs(&mut draft.tags, "license", values),
    }
  }
  pub fn set_code_snippet_repo(draft: &mut Draft, repo: &str, hint: Option<&str>) {
    let mut tag = pair("repo", repo);
    tag.extend(hint.filter(|s| !s.is_empty()).map(str::to_owned));
    singleton(&mut draft.tags, tag);
  }
  pub fn add_code_snippet_dependency(draft: &mut Draft, dep: &str) {
    draft.tags.push(pair("dep", dep));
  }
  pub fn remove_code_snippet_dependency(draft: &mut Draft, dep: &str) {
    remove(&mut draft.tags, "dep", dep);
  }
  pub fn set_code_snippet_dependencies(draft: &mut Draft, deps: &[String]) {
    replace_pairs(&mut draft.tags, "dep", deps);
  }
}

pub mod picture_post {
  use super::*;
  pub fn set_image_metadata(draft: &mut Draft, pictures: &[FileMetadataFields]) {
    for image in pictures {
      for (name, value) in [("x", &image.sha256), ("m", &image.mime_type)] {
        if let Some(value) = value.as_ref().filter(|s| !s.is_empty()) {
          include(&mut draft.tags, pair(name, value));
        }
      }
    }
  }
}

pub mod file_metadata {
  use super::*;
  use crate::factory::operations::tag;
  macro_rules! fields {
    ($($func:ident, $name:literal;)+) => {
      $(pub fn $func(draft:&mut Draft,value:Option<&str>){optional(draft,$name,value);})+
    };
  }
  fields! {
    set_file_url,"url";
    set_file_type,"m";
    set_file_sha256,"x";
    set_original_file_sha256,"ox";
    set_file_dimensions,"dim";
    set_file_magnet,"magnet";
    set_file_infohash,"i";
    set_file_thumbnail,"thumb";
    set_file_image,"image";
    set_file_summary,"summary";
    set_file_alt,"alt";
    set_file_blurhash,"blurhash";
  }
  pub fn set_file_size(draft: &mut Draft, size: Option<u64>) {
    optional(draft, "size", size.map(|n| n.to_string()).as_deref());
  }
  pub fn add_fallback_url(draft: &mut Draft, url: &str, replace: bool) {
    tag::add_name_value_tag(&mut draft.tags, pair("fallback", url), replace);
  }
  pub fn remove_fallback_url(draft: &mut Draft, url: &str) {
    remove(&mut draft.tags, "fallback", url);
  }
  pub fn clear_fallback_urls(draft: &mut Draft) {
    clear(&mut draft.tags, "fallback");
  }
  pub fn set_fallback_urls(draft: &mut Draft, urls: &[String]) {
    replace_pairs(&mut draft.tags, "fallback", urls);
  }

  pub fn set_file_metadata(draft: &mut Draft, fields: &FileMetadataFields) {
    for (name, value) in [
      ("url", fields.url.as_deref()),
      ("m", fields.mime_type.as_deref()),
      ("x", fields.sha256.as_deref()),
      ("ox", fields.original_sha256.as_deref()),
      ("size", fields.size.map(|s| s.to_string()).as_deref()),
      ("dim", fields.dimensions.as_deref()),
      ("magnet", fields.magnet.as_deref()),
      ("i", fields.infohash.as_deref()),
      ("thumb", fields.thumbnail.as_deref()),
      ("image", fields.image.as_deref()),
      ("summary", fields.summary.as_deref()),
      ("alt", fields.alt.as_deref()),
      ("blurhash", fields.blurhash.as_deref()),
    ] {
      if let Some(value) = value {
        set(draft, name, value);
      }
    }
    if !fields.fallback.is_empty() {
      set_fallback_urls(draft, &fields.fallback);
    }
  }
}
