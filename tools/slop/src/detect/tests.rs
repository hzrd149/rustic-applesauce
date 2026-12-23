use super::*;

fn rules(source: &str) -> Vec<(&'static str, usize, bool)> {
  let file = syn::parse_file(source).expect("fixture should be valid Rust syntax");
  inspect(&file)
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
fn ignores_strings_comments_and_contextual_expect() {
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
