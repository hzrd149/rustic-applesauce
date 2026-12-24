//! Read-only Rust source checks, independent of the application build.

mod detect;
mod modules;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

const POLICY: &str = "tools/slop/min-score";

fn minimum() -> Result<usize, String> {
  let text = fs::read_to_string(POLICY).map_err(|error| format!("{POLICY}: {error}"))?;
  text
    .trim()
    .parse::<usize>()
    .ok()
    .filter(|n| *n <= 100)
    .ok_or_else(|| format!("{POLICY} must contain one integer between 0 and 100"))
}

fn sources() -> Result<Vec<PathBuf>, String> {
  // Include new local files, but never walk ignored builds or dependencies.
  let output = Command::new("git")
    .args([
      "ls-files",
      "-z",
      "--cached",
      "--others",
      "--exclude-standard",
      "--",
      "*.rs",
    ])
    .output()
    .map_err(|error| format!("git ls-files: {error}"))?;
  if !output.status.success() {
    return Err(format!(
      "git ls-files: {}",
      String::from_utf8_lossy(&output.stderr)
    ));
  }
  let paths = String::from_utf8(output.stdout).map_err(|_| "non-UTF-8 Rust source path")?;
  Ok(paths.split_terminator('\0').map(PathBuf::from).collect())
}

fn scan() -> Result<bool, String> {
  let minimum = minimum()?;
  let mut findings = BTreeMap::new();
  let mut modules = modules::Modules::default();
  for path in sources()? {
    // An unstaged deletion still has an index entry. Do not follow symlinks.
    match path.symlink_metadata() {
      Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
      Err(error) => return Err(format!("{}: {error}", path.display())),
      Ok(meta) if !meta.is_file() => {
        return Err(format!("{} is not a regular file", path.display()));
      }
      Ok(_) => {}
    }
    let source =
      fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let file = syn::parse_file(&source)
      .map_err(|error| format!("{}:{}: {error}", path.display(), error.span().start().line))?;
    modules.record(&path, &file);
    findings.insert(path, detect::inspect(&file, &source));
  }
  let total = findings.len();
  if total == 0 {
    return Err("no Rust files to check".into());
  }
  let library = modules.library();
  let mut clean = 0;
  let mut issues = 0;
  for (path, mut items) in findings {
    items.retain(|item| !item.library_only || library.contains(&path));
    if items.is_empty() {
      clean += 1;
    }
    issues += items.len();
    items.sort_by_key(|item| (item.line, item.rule));
    for item in items {
      println!(
        "{}:{}: [{}] {}",
        path.display(),
        item.line,
        item.rule,
        item.message
      );
    }
  }
  // Round down so one finding always matters at a perfect-score minimum.
  let score = clean * 100 / total;
  let plural = if issues == 1 { "" } else { "s" };
  println!(
    "Rust slop score {score}/100 (minimum {minimum}) — {clean}/{total} files clean, {issues} finding{plural}"
  );
  Ok(score >= minimum)
}

fn main() -> ExitCode {
  match scan() {
    Ok(true) => ExitCode::SUCCESS,
    Ok(false) => ExitCode::FAILURE,
    Err(error) => {
      eprintln!("Cannot score Rust sources: {error}");
      ExitCode::from(2)
    }
  }
}
