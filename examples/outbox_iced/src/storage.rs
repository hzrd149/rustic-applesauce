//! Preferences and explicitly saved public notes only. Authentication is always in memory.

use std::{fs, io, io::Read, path::PathBuf};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::model::{Note, Person};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bookmark {
  pub note: Note,
  pub author: Person,
}

pub struct Storage(pub Option<PathBuf>);

impl Storage {
  pub fn local() -> Self {
    Self(dirs::data_local_dir().map(|dir| dir.join("rustic-applesauce").join("outbox-iced")))
  }

  pub fn load<T: DeserializeOwned + Default>(&self, name: &str) -> T {
    self
      .0
      .as_ref()
      .and_then(|path| fs::File::open(path.join(name)).ok())
      .and_then(|file| serde_json::from_reader(file.take(8 * 1024 * 1024)).ok())
      .unwrap_or_default()
  }

  // Write beside the existing file so a cancelled write cannot lose earlier bookmarks.
  pub fn save(&self, name: &str, value: &impl Serialize) -> io::Result<()> {
    let dir = self.0.as_ref().ok_or(io::ErrorKind::NotFound)?;
    fs::create_dir_all(dir)?;
    let mut pending = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut pending, value)?;
    pending.persist(dir.join(name))?;
    Ok(())
  }
}
