use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_REPO: AtomicUsize = AtomicUsize::new(0);
const CLEAN: &str = "pub fn answer() -> u32 { 42 }\n";
const DIRTY: &str = "pub fn answer() -> u32 { todo!() }\n";

struct TestRepo(PathBuf);

impl TestRepo {
  fn new() -> Self {
    let path = std::env::temp_dir().join(format!(
      "rustic-slop-test-{}-{}",
      std::process::id(),
      NEXT_REPO.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    let repo = Self(path);
    repo.git(&["init", "--quiet"]);
    repo.write(".gitignore", "target/\n");
    repo.minimum("100\n");
    repo
  }

  fn write(&self, path: &str, contents: &str) {
    let path = self.0.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, contents).unwrap();
  }

  fn minimum(&self, contents: &str) {
    self.write("tools/slop/min-score", contents);
  }

  fn git(&self, args: &[&str]) {
    let output = Command::new("git")
      .args(args)
      .current_dir(&self.0)
      .output()
      .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
  }

  fn run(&self) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rustic-slop"))
      .current_dir(&self.0)
      .output()
      .unwrap()
  }

  fn assert_exit(&self, expected: i32) {
    let output = self.run();
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
  }
}

impl Drop for TestRepo {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn shared_minimum_gates_tracked_and_untracked_rust_files() {
  let repo = TestRepo::new();
  repo.write("src/clean.rs", CLEAN);
  repo.git(&["add", "src/clean.rs"]);
  repo.write("target/generated.rs", DIRTY);
  repo.assert_exit(0);

  repo.write("src/untracked.rs", DIRTY);
  repo.assert_exit(1);

  repo.minimum("50\n");
  repo.assert_exit(0);
  repo.minimum("51\n");
  repo.assert_exit(1);

  assert_eq!(
    fs::read_to_string(repo.0.join("src/clean.rs")).unwrap(),
    CLEAN
  );
  assert_eq!(
    fs::read_to_string(repo.0.join("src/untracked.rs")).unwrap(),
    DIRTY
  );
  assert_eq!(
    fs::read_to_string(repo.0.join("target/generated.rs")).unwrap(),
    DIRTY
  );
}

#[test]
fn comment_findings_share_the_file_score_and_report_the_original_line() {
  let repo = TestRepo::new();
  repo.write("src/lib.rs", CLEAN);
  let fixture = r#"fn example() {
  let raw = r"// TODO: fixture";
  // Let's handle this gracefully.
  let mut count = 0;
  count += 1; // Increment the counter
}"#;
  repo.write("examples/demo.rs", fixture);
  let output = repo.run();
  assert_eq!(output.status.code(), Some(1));
  let stdout = String::from_utf8(output.stdout).unwrap();
  assert!(
    stdout.contains("examples/demo.rs:3: [comment-filler]"),
    "{stdout}"
  );
  assert!(
    stdout.contains("examples/demo.rs:5: [comment-narration]"),
    "{stdout}"
  );
  assert!(
    stdout.contains("50/100 (minimum 100) — 1/2 files clean, 2 findings"),
    "{stdout}"
  );
  repo.minimum("50");
  repo.assert_exit(0);
  assert_eq!(
    fs::read_to_string(repo.0.join("examples/demo.rs")).unwrap(),
    fixture
  );
}

#[test]
fn invalid_or_missing_minimum_fails_closed() {
  let repo = TestRepo::new();
  repo.write("src/clean.rs", CLEAN);
  for invalid in ["", "not a number\n", "101\n", "50\n100\n"] {
    repo.minimum(invalid);
    repo.assert_exit(2);
  }
  fs::remove_file(repo.0.join("tools/slop/min-score")).unwrap();
  repo.assert_exit(2);
}

#[test]
fn repository_without_rust_files_fails_closed() {
  let repo = TestRepo::new();
  repo.assert_exit(2);
}

#[test]
fn respects_test_and_binary_modules_without_hiding_shared_library_code() {
  let repo = TestRepo::new();
  let unchecked = "fn read(v: Option<u32>) -> u32 { v.unwrap() }";
  repo.write(
    "src/lib.rs",
    r#"
      mod api;
      #[cfg(test)]
      mod harness;
      #[cfg(test)]
      #[path = "other.rs"]
      mod helpers;
    "#,
  );
  repo.write("src/api.rs", "mod shared;");
  repo.write(
    "src/harness/mod.rs",
    r#"
      mod nested;
      #[path = "../fixtures.rs"]
      mod fixtures;
      #[path = "../api/shared.rs"]
      mod shared;
    "#,
  );
  repo.write("src/harness/nested.rs", unchecked);
  repo.write("src/fixtures.rs", unchecked);
  repo.write("src/other.rs", unchecked);
  repo.write("src/main.rs", "mod cli; fn main() { println!(\"demo\"); }");
  repo.write("src/cli.rs", unchecked);
  repo.write("src/api/shared.rs", CLEAN);
  repo.assert_exit(0);

  repo.write("src/api/shared.rs", unchecked);
  let output = repo.run();
  assert_eq!(output.status.code(), Some(1));
  let stdout = String::from_utf8(output.stdout).unwrap();
  assert!(stdout.contains("shared.rs:1: [unwrap]"), "{stdout}");
  assert!(stdout.contains("1 finding"), "{stdout}");
}

#[test]
fn unparseable_source_fails_even_with_a_zero_minimum() {
  let repo = TestRepo::new();
  repo.minimum("0");
  repo.write("src/broken.rs", "fn oops( {");
  let output = repo.run();
  assert_eq!(output.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&output.stderr).contains("broken.rs"));
}
