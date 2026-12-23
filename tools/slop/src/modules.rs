//! Follow Rust module declarations so a test helper does not need a special filename.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use syn::{Attribute, Expr, ExprLit, Item, Lit};

use crate::detect::test_only;

// Git lists a single repository-relative name even for modules referenced via `..`.
fn explicit_path(parent: &Path, attr: &Attribute) -> Option<PathBuf> {
  if !attr.path().is_ident("path") {
    return None;
  }
  let Expr::Lit(ExprLit {
    lit: Lit::Str(lit), ..
  }) = &attr.meta.require_name_value().ok()?.value
  else {
    return None;
  };
  let mut path = parent.to_owned();
  for part in Path::new(&lit.value()).components() {
    match part {
      Component::ParentDir if path.pop() => {}
      Component::CurDir => {}
      Component::Normal(name) => path.push(name),
      _ => return None,
    }
  }
  Some(path)
}

#[derive(Default)]
pub(super) struct Modules {
  children: HashMap<PathBuf, Vec<PathBuf>>,
  declared: HashSet<PathBuf>,
}

impl Modules {
  pub(super) fn record(&mut self, path: &Path, file: &syn::File) {
    if !path.starts_with("src") {
      return;
    }
    let parent = path.parent().expect("source is under src");
    let dir = if path.ends_with("mod.rs")
      || path == Path::new("src/lib.rs")
      || path == Path::new("src/main.rs")
    {
      parent.to_owned()
    } else {
      path.with_extension("")
    };
    self.children.entry(path.to_owned()).or_default();
    self.collect(path, &dir, parent, &file.items, test_only(&file.attrs));
  }

  fn collect(&mut self, path: &Path, dir: &Path, parent: &Path, items: &[Item], in_test: bool) {
    for item in items {
      let Item::Mod(module) = item else { continue };
      let tests = in_test || test_only(&module.attrs);
      let name = module.ident.to_string();
      let base = dir.join(name.trim_start_matches("r#"));
      let explicit = module
        .attrs
        .iter()
        .find_map(|attr| explicit_path(parent, attr));
      if let Some((_, nested)) = &module.content {
        let nested_dir = explicit.unwrap_or(base);
        self.collect(path, &nested_dir, &nested_dir, nested, tests);
      } else {
        let child = explicit.unwrap_or_else(|| {
          let flat = base.with_extension("rs");
          if flat.is_file() {
            flat
          } else {
            base.join("mod.rs")
          }
        });
        self.declared.insert(child.clone());
        if !tests {
          self
            .children
            .entry(path.to_owned())
            .or_default()
            .push(child);
        }
      }
    }
  }

  pub(super) fn library(&self) -> HashSet<PathBuf> {
    // Check undeclared src files too, including work in progress. Only follow
    // production edges, even when a file is shared with the binary or tests.
    let mut pending: Vec<_> = self
      .children
      .keys()
      .filter(|path| {
        path.as_path() == Path::new("src/lib.rs")
          || !self.declared.contains(*path)
            && !path.starts_with("src/bin")
            && path.as_path() != Path::new("src/main.rs")
      })
      .cloned()
      .collect();
    let mut library = HashSet::new();
    while let Some(path) = pending.pop() {
      if library.insert(path.clone())
        && let Some(children) = self.children.get(&path)
      {
        pending.extend(children.iter().cloned());
      }
    }
    library
  }
}
