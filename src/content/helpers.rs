use crate::{
  common::helpers::{MediaAttachment, get_sha256_from_parsed_url},
  helpers::{Tokens, convert_to_url},
};

pub fn get_media_attachment_urls_from_content(content: &str) -> Vec<MediaAttachment> {
  Tokens::LINK
    .find_iter(content)
    .filter_map(|m| {
      let url = convert_to_url(m.as_str()).ok()?;
      Some(MediaAttachment {
        sha256: Some(get_sha256_from_parsed_url(&url)?),
        url: Some(url.into()),
        ..Default::default()
      })
    })
    .collect()
}
