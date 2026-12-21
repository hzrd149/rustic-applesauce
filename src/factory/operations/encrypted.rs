use zeroize::Zeroizing;

use crate::factory::{CachedTemplate, EncryptionMethod, FactoryError, Operation, Tags};
use crate::helpers::parse_hidden_tags;
use crate::signers::Signer;

use super::public_key;

pub async fn set_encrypted_content(
  draft: &mut CachedTemplate,
  recipient: &str,
  plaintext: &str,
  signer: &dyn Signer,
  method: Option<EncryptionMethod>,
) -> Result<(), FactoryError> {
  let kind = draft.template.kind;
  let method = method
    .or_else(|| draft.encryption_method())
    .ok_or(FactoryError::UnsupportedEncryption(kind))?;
  let content = match method {
    EncryptionMethod::Nip04 => signer.nip04_encrypt(recipient, plaintext).await?,
    EncryptionMethod::Nip44 => signer.nip44_encrypt(recipient, plaintext).await?,
  };
  draft.template.content = content;
  draft.cache = Default::default();
  draft.cache.set(
    crate::helpers::ENCRYPTED_CONTENT_SYMBOL,
    Zeroizing::new(plaintext.to_owned()),
  );
  Ok(())
}

pub async fn set_hidden_content(
  draft: &mut CachedTemplate,
  plaintext: &str,
  signer: &dyn Signer,
  method: Option<EncryptionMethod>,
) -> Result<(), FactoryError> {
  let recipient = public_key(signer).await?;
  set_encrypted_content(draft, &recipient, plaintext, signer, method).await
}

async fn read_hidden_tags(
  draft: &CachedTemplate,
  signer: &dyn Signer,
) -> Result<(String, EncryptionMethod, Tags), FactoryError> {
  let kind = draft.template.kind;
  let method = draft
    .encryption_method()
    .filter(|_| draft.can_have_hidden_tags())
    .ok_or(FactoryError::UnsupportedHiddenTags(kind))?;
  let pubkey = public_key(signer).await?;
  let tags = if draft.template.content.is_empty() {
    Vec::new()
  } else if let Some(tags) = draft.hidden_tags() {
    tags
  } else if draft.encrypted_content().is_some() {
    return Err(FactoryError::InvalidHiddenTags);
  } else {
    let ciphertext = &draft.template.content;
    let plaintext = Zeroizing::new(match method {
      EncryptionMethod::Nip04 => signer.nip04_decrypt(&pubkey, ciphertext).await?,
      EncryptionMethod::Nip44 => signer.nip44_decrypt(&pubkey, ciphertext).await?,
    });
    parse_hidden_tags(&plaintext).ok_or(FactoryError::InvalidHiddenTags)?
  };
  Ok((pubkey, method, tags))
}

async fn write_hidden_tags(
  draft: &mut CachedTemplate,
  signer: &dyn Signer,
  pubkey: &str,
  method: EncryptionMethod,
  tags: &Tags,
) -> Result<(), FactoryError> {
  let plaintext = Zeroizing::new(serde_json::to_string(tags).expect("a string array is JSON"));
  set_encrypted_content(draft, pubkey, &plaintext, signer, Some(method)).await
}

pub async fn modify_hidden_tags(
  draft: &mut CachedTemplate,
  signer: &dyn Signer,
  op: impl FnOnce(&Tags, &mut Tags) -> Result<(), FactoryError>,
) -> Result<(), FactoryError> {
  let (pubkey, method, tags) = read_hidden_tags(draft, signer).await?;
  let mut tags = Zeroizing::new(tags);
  op(&draft.template.tags, &mut tags)?;
  write_hidden_tags(draft, signer, &pubkey, method, &tags).await
}

pub async fn modify_hidden_tags_async(
  draft: &mut CachedTemplate,
  signer: &dyn Signer,
  operation: Operation<Tags, Tags>,
) -> Result<(), FactoryError> {
  let (pubkey, method, tags) = read_hidden_tags(draft, signer).await?;
  let tags = Zeroizing::new(operation(tags).await?);
  write_hidden_tags(draft, signer, &pubkey, method, &tags).await
}
