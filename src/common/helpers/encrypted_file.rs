use super::FileDecryptionFields;
use aes_gcm::{
  Aes256Gcm, AesGcm,
  aead::{
    Aead, KeyInit,
    consts::{U12, U16},
  },
};
use rand::{RngCore, rngs::OsRng};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub const ENCRYPTED_FILE_ALGORITHM: &str = "aes-gcm";
pub type FileData = [u8];

pub struct EncryptedFile {
  pub ciphertext: Vec<u8>,
  pub algorithm: &'static str,
  pub key: String,
  pub nonce: String,
  pub sha256: String,
  pub original_sha256: String,
  pub size: u64,
}

#[derive(thiserror::Error, Debug, PartialEq, Eq)]
pub enum FileEncryptionError {
  #[error("Unsupported encryption algorithm {0}")]
  Unsupported(String),
  #[error("Missing decryption key or nonce")]
  MissingKeyOrNonce,
  #[error("Invalid decryption key or nonce")]
  InvalidKeyOrNonce,
  #[error("Encrypted file hash does not match")]
  CiphertextHash,
  #[error("Failed to decrypt file")]
  Decryption,
  #[error("Failed to encrypt file")]
  Encryption,
  #[error("Decrypted file hash does not match")]
  PlaintextHash,
}

fn hash_hex(bytes: &[u8]) -> String {
  hex::encode(Sha256::digest(bytes))
}

pub fn encrypt_file(
  data: &(impl AsRef<FileData> + ?Sized),
) -> Result<EncryptedFile, FileEncryptionError> {
  let data = data.as_ref();
  let mut key = Zeroizing::new([0u8; 32]);
  let mut nonce = [0u8; 12];
  OsRng.fill_bytes(&mut *key);
  OsRng.fill_bytes(&mut nonce);
  Aes256Gcm::new((&*key).into())
    .encrypt((&nonce).into(), data)
    .map(|ciphertext| EncryptedFile {
      size: ciphertext.len() as u64,
      sha256: hash_hex(&ciphertext),
      original_sha256: hash_hex(data),
      ciphertext,
      algorithm: ENCRYPTED_FILE_ALGORITHM,
      key: hex::encode(key.as_slice()),
      nonce: hex::encode(nonce),
    })
    .or(Err(FileEncryptionError::Encryption))
}

fn check_hash(data: &[u8], expected: Option<&str>) -> bool {
  expected.is_none_or(|value| value.is_empty() || hash_hex(data).eq_ignore_ascii_case(value))
}

pub fn decrypt_file(
  data: &(impl AsRef<FileData> + ?Sized),
  fields: &FileDecryptionFields,
) -> Result<Vec<u8>, FileEncryptionError> {
  decrypt_bytes(data.as_ref(), fields)
}

fn decrypt_bytes(
  data: &FileData,
  fields: &FileDecryptionFields,
) -> Result<Vec<u8>, FileEncryptionError> {
  use FileEncryptionError::*;
  if let Some(algorithm) = &fields.encryption_algorithm
    && !algorithm.eq_ignore_ascii_case(ENCRYPTED_FILE_ALGORITHM)
  {
    return Err(Unsupported(algorithm.clone()));
  }
  let key = fields
    .decryption_key
    .as_deref()
    .filter(|s| !s.is_empty())
    .ok_or(MissingKeyOrNonce)?;
  let nonce = fields
    .decryption_nonce
    .as_deref()
    .filter(|s| !s.is_empty())
    .ok_or(MissingKeyOrNonce)?;
  if !check_hash(data, fields.sha256.as_deref()) {
    return Err(CiphertextHash);
  }
  if !matches!(key.len(), 32 | 48 | 64) || !matches!(nonce.len(), 24 | 32) {
    return Err(InvalidKeyOrNonce);
  }
  let key = Zeroizing::new(hex::decode(key).or(Err(InvalidKeyOrNonce))?);
  let nonce = hex::decode(nonce).or(Err(InvalidKeyOrNonce))?;
  // Newly encrypted files use a 96-bit nonce. Older NIP-17 clients also use 128 bits.
  macro_rules! decrypt {
    ($key_type:ty,$iv_len:ty) => {{
      let cipher = AesGcm::<$key_type, $iv_len>::new_from_slice(&key).or(Err(InvalidKeyOrNonce))?;
      cipher.decrypt(aes_gcm::Nonce::<$iv_len>::from_slice(&nonce), data)
    }};
  }
  let plaintext = match (key.len(), nonce.len()) {
    (16, 12) => decrypt!(aes::Aes128, U12),
    (16, 16) => decrypt!(aes::Aes128, U16),
    (24, 12) => decrypt!(aes::Aes192, U12),
    (24, 16) => decrypt!(aes::Aes192, U16),
    (32, 12) => decrypt!(aes::Aes256, U12),
    _ => decrypt!(aes::Aes256, U16),
  }
  .or(Err(Decryption))?;
  if !check_hash(&plaintext, fields.original_sha256.as_deref()) {
    return Err(PlaintextHash);
  }
  Ok(plaintext)
}

#[cfg(test)]
mod tests {
  use super::*;
  use FileEncryptionError::*;
  const PLAINTEXT: &[u8] = b"hello encrypted file";

  #[test]
  fn encrypted_files_use_fresh_keys_and_verify_both_hashes() {
    let encrypted = encrypt_file(PLAINTEXT).unwrap();
    let another = encrypt_file(PLAINTEXT).unwrap();
    assert_eq!(encrypted.algorithm, ENCRYPTED_FILE_ALGORITHM);
    assert_eq!(encrypted.algorithm, "aes-gcm");
    assert_ne!(encrypted.key, another.key);
    assert_ne!(encrypted.nonce, another.nonce);
    assert_eq!(encrypted.key.len(), 64);
    assert_eq!(encrypted.nonce.len(), 24);
    assert_eq!(encrypted.size, encrypted.ciphertext.len() as u64);
    let mut fields = FileDecryptionFields {
      encryption_algorithm: Some("AES-GCM".into()),
      decryption_key: Some(encrypted.key),
      decryption_nonce: Some(encrypted.nonce),
      sha256: Some(encrypted.sha256.to_uppercase()),
      original_sha256: Some(encrypted.original_sha256),
      ..Default::default()
    };
    let mut data = encrypted.ciphertext;
    assert_eq!(decrypt_file(&data, &fields).unwrap(), PLAINTEXT);
    fields.original_sha256 = Some("00".repeat(32));
    assert_eq!(decrypt_file(&data, &fields), Err(PlaintextHash));
    data[0] ^= 1;
    assert_eq!(decrypt_file(&data, &fields), Err(CiphertextHash));
    fields.sha256 = None;
    assert_eq!(decrypt_file(&data, &fields), Err(Decryption));
    let blob: std::sync::Arc<FileData> = PLAINTEXT.into();
    let protected = encrypt_file(&blob).unwrap();
    let cipher_blob: std::sync::Arc<FileData> = protected.ciphertext.into();
    let metadata = FileDecryptionFields {
      decryption_key: Some(protected.key),
      decryption_nonce: Some(protected.nonce),
      ..Default::default()
    };
    assert_eq!(
      decrypt_file(&cipher_blob, &metadata).unwrap(),
      blob.as_ref()
    );
  }

  #[test]
  fn decrypts_web_crypto_files_with_standard_and_legacy_nonces() {
    // WebCrypto subtle.encrypt with raw keys of 0x01 bytes and IVs of 0x02 bytes.
    for (key_size, nonce_size, hex_data) in [
      (
        16,
        12,
        "3b817c0fa90e2312f4927744c6841e7b3d242558dea7a4e1554f98e268f0f3b18c8dc555",
      ),
      (
        16,
        16,
        "81c5771b89151897ea04e72b625068d941e323562dcb0d7ee3cdfb0eddfd9c4d250bef4b",
      ),
      (
        24,
        12,
        "475985cb9f7b7ce92a0a5f7cbbf67af92e87115498c359c50555b08bd6b0cdc344a90010",
      ),
      (
        24,
        16,
        "909fdd3d33103110bea9597721a5484a94fb658128bde1c7cd4f580b5609281bfe0dd38a",
      ),
      (
        32,
        12,
        "6fb3a5252577a493b0bec5b828c2a692c4dcbd8a689d3439ad43c91eab9f8057a87c772b",
      ),
      (
        32,
        16,
        "1853fb26b0e14a7abd5e0b6cd13fb70a90d0f54d002ad58786dcc7e3c19dd1340acbd4ca",
      ),
    ] {
      let fields = FileDecryptionFields {
        decryption_key: Some("01".repeat(key_size)),
        decryption_nonce: Some("02".repeat(nonce_size)),
        ..Default::default()
      };
      assert_eq!(
        decrypt_file(&hex::decode(hex_data).unwrap(), &fields).unwrap(),
        PLAINTEXT
      );
    }
  }

  #[test]
  fn rejects_missing_or_malformed_encrypted_file_metadata() {
    let mut fields = FileDecryptionFields::default();
    assert_eq!(decrypt_file(&[], &fields), Err(MissingKeyOrNonce));
    fields.encryption_algorithm = Some("other".into());
    assert_eq!(decrypt_file(&[], &fields), Err(Unsupported("other".into())));
    fields.encryption_algorithm = None;
    fields.decryption_key = Some("zz".repeat(32));
    fields.decryption_nonce = Some("02".repeat(12));
    assert_eq!(decrypt_file(&[], &fields), Err(InvalidKeyOrNonce));
    fields.decryption_key = Some("01".repeat(32));
    fields.decryption_nonce = Some("zz".repeat(12));
    assert_eq!(decrypt_file(&[], &fields), Err(InvalidKeyOrNonce));
    fields.decryption_nonce = Some("02".into());
    assert_eq!(decrypt_file(&[], &fields), Err(InvalidKeyOrNonce));
    fields.decryption_key = Some("01".into());
    assert_eq!(decrypt_file(&[], &fields), Err(InvalidKeyOrNonce));
    fields.decryption_nonce = Some(String::new());
    assert_eq!(decrypt_file(&[], &fields), Err(MissingKeyOrNonce));
    fields.decryption_key = Some(String::new());
    assert_eq!(decrypt_file(&[], &fields), Err(MissingKeyOrNonce));
  }
}
