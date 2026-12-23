use super::*;

fn rules(source: &str) -> Vec<(&'static str, usize, bool)> {
  let file = syn::parse_file(source).expect("fixture should be valid Rust syntax");
  inspect(&file, source)
    .into_iter()
    .map(|finding| (finding.rule, finding.line, finding.library_only))
    .collect()
}

#[test]
fn detects_high_signal_rust_syntax() {
  let source = r#"#![allow(clippy::all)]
fn example() {
  todo!();
  std::unimplemented!();
  dbg!(42);
  value.unwrap();
  result.unwrap_err();
  eprintln!("oops");
  panic!("oops");
}"#;
  assert_eq!(
    rules(source),
    [
      ("broad-allow", 1, false),
      ("unfinished", 3, false),
      ("unfinished", 4, false),
      ("debug-macro", 5, false),
      ("unwrap", 6, true),
      ("unwrap", 7, true),
      ("console-print", 8, true),
      ("panic", 9, true),
    ]
  );
}

#[test]
fn ignores_syntax_quoted_in_prose_or_strings_and_contextual_expect() {
  let source = r#"#![allow(dead_code)]
fn example() {
  // Unfinished? todo!(), panic!(), dbg!(), x.unwrap().
  let text = "todo!(); x.unwrap(); println!()";
  let value = result.expect("could not load configuration");
  let value = value.unwrap_or_default();
  tracing::debug!("value obtained: {value}");
}"#;
  assert!(rules(source).is_empty());
}

#[test]
fn finds_narration_only_when_the_adjacent_operation_agrees() {
  let source = r#"// This function fetches the user.
fn fetch_user() {
  // Initialize the counter.
  let mut counter = 0;
  counter += 1; // Increment the counter
  // Read the next frame
  let result = socket.read_next_frame();
  /* Return the result. */ return result;
}"#;
  assert_eq!(
    rules(source),
    [1, 3, 5, 6, 8].map(|line| ("comment-narration", line, false))
  );
}

#[test]
fn distinguishes_named_operations_from_incidental_arguments() {
  let source = r#"fn update() {
  // Initialize the counter
  let state = read(counter);
  // Increment the retry count.
  self.retry_count += 1;
  count.fetch_sub(1, Relaxed); // Decrement the counter
  // Step 1: Loop over the items.
  for item in items {}
  // Return the result
  return transform(result);
}"#;
  assert_eq!(
    rules(source),
    [4, 6, 7].map(|line| ("comment-narration", line, false))
  );
}

#[test]
fn separates_unfinished_notes_from_design_rationale() {
  let source = r#"// Implementation note: wake only after dropping the guard.
// Implementation note: FIXME: implement the retry.
// --- Setup
// Prompt: fill in the missing pieces
// Insert your logic here.
// Here we simply handle the error.
// Some(value)
// SAFETY: count never exceeds the length of the allocation.
"#;
  assert_eq!(
    rules(source),
    [
      ("comment-placeholder", 2, false),
      ("comment-divider", 3, false),
      ("comment-placeholder", 4, false),
      ("comment-placeholder", 5, false),
      ("comment-filler", 6, false),
    ]
  );
}

#[test]
fn nested_comments_and_literal_newlines_preserve_the_next_diagnostic_line() {
  let source = r##"#!/usr/bin/env rust-script
const EXAMPLE: &str = r#"// TODO: sample
  /* ignored */"#;
/* Keep /* this */ explanation.
   The protocol requires the callback to finish first. */
// Step 2: Let's start.
fn start() {}"##;
  assert_eq!(rules(source), [("comment-filler", 6, false)]);
}

#[test]
fn reports_disabled_rust_as_comments_without_running_syntax_rules_on_it() {
  let source = r#"fn run() {
  // let obsolete = value.unwrap();
  /* tx.send(event).await?; */
  // if debug {
  //   dbg!(event);
  // }
  // let old = load(
  //   user_id,
  // );
}"#;
  assert_eq!(
    rules(source),
    [2, 3, 4, 5, 7].map(|line| ("commented-code", line, false))
  );
}

#[test]
fn reports_commented_compound_assignments() {
  for op in ["+=", "-=", "*=", "/=", "%=", "^=", "&=", "|=", "<<=", ">>="] {
    assert_eq!(
      rules(&format!("// count {op} 1;")),
      [("commented-code", 1, false)],
      "{op}"
    );
  }
  assert!(rules("// count + 1;\n// flags == READY;").is_empty());
}

#[test]
fn reports_the_physical_line_inside_blocks_and_macros() {
  let source = r#"// ===== Initialization =====
#[test]
fn fixture() {
  run! {
    /*
     * Let's handle this gracefully.
     * TODO: implement this
     */
    work(); // Assistant: replace this with the real implementation
    // ─────────
    // ... existing code ...
  }
}"#;
  assert_eq!(
    rules(&source.replace('\n', "\r\n")),
    [
      ("comment-divider", 1, false),
      ("comment-filler", 6, false),
      ("comment-placeholder", 7, false),
      ("comment-placeholder", 9, false),
      ("comment-divider", 10, false),
      ("comment-placeholder", 11, false),
    ]
  );
}

#[test]
fn preserves_rustdoc_literals_and_reasons_for_the_code() {
  let source = r##"#!/usr/bin/env rust-script
//! Let's handle this gracefully.
/*! TODO: example */
/// -----
/** let example = 0; */
fn fetch_user() {
  let url = "https://relay.example/path";
  let text = r#"// TODO: this is fixture text
    /* let disabled = 0; */"#;
  let bytes = br"// Let's do it.";
  let string = c"// FIXME";
  let slash = '/';
  /* The outer /* nested */ comment spans
     more than one line. */
  // Fetch the user before subscribing so the first reply has an owner.
  fetch_user();
  // Increment the counter before releasing the lock.
  counter += 1;
  // SAFETY: the owner keeps the allocation alive.
  // NIP-01 requires CLOSE after the final stored event.
  // Avoid calling poll() while holding the session lock.
  // The marker TODO is part of the wire format.
  // Return the result
  log("return_result");
}"##;
  assert!(rules(source).is_empty(), "{:?}", rules(source));
}

#[test]
fn scopes_library_checks_to_reusable_code() {
  let source = r#"#[cfg(all(test, feature = "extra"))]
mod tests {
  fn helper() {
    value.unwrap();
    println!();
    panic!();
    dbg!(1);
  }
}
#[tokio::test]
async fn async_test() {
  value.unwrap_err();
}
#[cfg(any(test, feature = "extra"))]
fn also_in_library() {
  value.unwrap();
}
fn regular() {
  #[cfg(test)]
  { value.unwrap(); }
  #[cfg(test)]
  if true { value.unwrap(); }
  value.unwrap();
}"#;
  assert_eq!(
    rules(source),
    [
      ("debug-macro", 7, false),
      ("unwrap", 16, true),
      ("unwrap", 23, true),
    ]
  );
}

#[test]
fn checks_nested_macro_tokens_once() {
  let source = r#"fn example() {
  tokio::select! {
    _ = result.unwrap() => {
      async_stream::stream! { yield value.unwrap_err(); }
      println!("{:?}", dbg!(42));
    }
  }
  assert_eq!(format!("{}", text.unwrap()), "literal.unwrap()");
}"#;
  assert_eq!(
    rules(source),
    [
      ("unwrap", 3, true),
      ("unwrap", 4, true),
      ("console-print", 5, true),
      ("debug-macro", 5, false),
      ("unwrap", 8, true),
    ]
  );
}

#[test]
fn reports_each_broad_attribute_even_in_test_code() {
  let source = r#"#![allow(unused, warnings, reason = "temporary")]
#[test]
#[cfg_attr(unix, allow(clippy::all))]
#[allow(unused_variables)]
fn fixture() {
  todo!();
}"#;
  assert_eq!(
    rules(source),
    [
      ("broad-allow", 1, false),
      ("broad-allow", 3, false),
      ("unfinished", 6, false),
    ]
  );
}

#[test]
fn catches_broad_attributes_in_macro_bodies() {
  let source = r#"macro_rules! example {
  () => { #[allow(warnings)] fn fixture() {} };
}"#;
  assert_eq!(rules(source), [("broad-allow", 2, false)]);
}

#[test]
fn respects_test_items_in_macro_bodies() {
  let source = r#"generate! {
    #[cfg(test)]
    fn fixture() { value.unwrap(); }
    #[test]
    fn case() { dbg!(value.unwrap()); }
    fn runtime() { value.unwrap(); }
  }"#;
  assert_eq!(
    rules(source),
    [("debug-macro", 5, false), ("unwrap", 6, true)]
  );
}
