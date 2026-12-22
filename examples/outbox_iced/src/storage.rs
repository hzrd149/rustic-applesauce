//! Preferences and explicitly saved public notes only. Authentication is always in memory.

use std::{
  fs,
  io::{self, Read, Write},
  path::PathBuf,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::model::{Note, Person};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bookmark {
  pub note: Note,
  pub author: Person,
}

pub struct Storage(pub Option<PathBuf>);

const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;

impl Storage {
  pub fn local() -> Self {
    Self(dirs::data_local_dir().map(|dir| dir.join("rustic-applesauce").join("outbox-iced")))
  }

  pub fn load<T: DeserializeOwned + Default>(&self, name: &str) -> T {
    self
      .0
      .as_ref()
      .and_then(|path| fs::File::open(path.join(name)).ok())
      .and_then(|file| serde_json::from_reader(file.take(MAX_FILE_BYTES as u64)).ok())
      .unwrap_or_default()
  }

  pub fn save(&self, name: &str, value: &impl Serialize) -> io::Result<()> {
    serde_json::to_vec(value)
      .map_err(Into::into)
      .and_then(|bytes| self.write(name, &bytes))
  }

  // Never replace a valid file with one too large to reopen. Write beside
  // the existing file so a cancelled write cannot lose earlier bookmarks.
  fn write(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > MAX_FILE_BYTES {
      return Err(io::ErrorKind::FileTooLarge.into());
    }
    let dir = self.0.as_ref().ok_or(io::ErrorKind::NotFound)?;
    let mut pending = fs::create_dir_all(dir).and_then(|_| tempfile::NamedTempFile::new_in(dir))?;
    pending.write_all(bytes).and_then(|_| {
      pending
        .persist(dir.join(name))
        .map(|_| ())
        .map_err(Into::into)
    })
  }
}
