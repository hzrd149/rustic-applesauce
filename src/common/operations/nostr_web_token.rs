use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClaimValue(Option<String>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimText(String);

impl From<Option<&str>> for ClaimValue {
  fn from(value: Option<&str>) -> Self {
    Self(value.map(str::to_owned))
  }
}
impl<T: Into<ClaimText>> From<T> for ClaimValue {
  fn from(value: T) -> Self {
    Self(Some(value.into().0))
  }
}
impl From<String> for ClaimText {
  fn from(value: String) -> Self {
    Self(value)
  }
}
impl From<&str> for ClaimText {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}
impl From<&String> for ClaimText {
  fn from(value: &String) -> Self {
    Self(value.clone())
  }
}
impl From<f64> for ClaimText {
  fn from(value: f64) -> Self {
    Self(match value {
      f64::INFINITY => "Infinity".to_owned(),
      f64::NEG_INFINITY => "-Infinity".to_owned(),
      value if value.is_nan() => "NaN".to_owned(),
      value => core::js_string(&serde_json::Value::from(value)),
    })
  }
}
macro_rules! claim_integer {
  ($($value:ty),+) => {
    $(impl From<$value> for ClaimText {
      fn from(value: $value) -> Self {
        // JS numbers have binary64 precision even for integer-valued claims.
        Self::from(value as f64)
      }
    })+
  }
}
claim_integer!(i32, u32, i64, u64);

pub fn set_issuer(draft: &mut Draft, value: Option<&str>) {
  optional(draft, "iss", value);
}
pub fn set_subject(draft: &mut Draft, value: Option<&str>) {
  optional(draft, "sub", value);
}

macro_rules! timestamps {
  ($($func:ident=>$name:literal),+) => {
    $(pub fn $func(draft:&mut Draft,value:Option<u64>) {
      optional(draft,$name,value.map(|n|n.to_string()).as_deref());
    })+
  };
}
timestamps!(set_issued_at=>"iat",set_expiration=>"exp",set_not_before=>"nbf");

pub fn add_audience(draft: &mut Draft, value: &str, replace: bool) {
  add_claim(draft, "aud", value, replace);
}
pub fn remove_audience(draft: &mut Draft, value: &str) {
  remove(&mut draft.tags, "aud", value);
}
pub fn clear_audiences(draft: &mut Draft) {
  clear(&mut draft.tags, "aud");
}
pub fn set_audiences(draft: &mut Draft, values: &[String]) {
  replace_pairs(&mut draft.tags, "aud", values);
}
pub fn set_claim(draft: &mut Draft, name: &str, value: impl Into<ClaimValue>) {
  optional(draft, name, value.into().0.as_deref());
}
pub fn add_claim(draft: &mut Draft, name: &str, value: impl Into<ClaimText>, replace: bool) {
  let tag = vec![name.to_owned(), value.into().0];
  if replace {
    include(&mut draft.tags, tag);
  } else {
    draft.tags.push(tag);
  }
}
pub fn remove_claim(draft: &mut Draft, name: &str, value: impl Into<ClaimValue>) {
  if let Some(value) = value.into().0 {
    remove(&mut draft.tags, name, &value);
  } else {
    clear_claim(draft, name);
  }
}
pub fn clear_claim(draft: &mut Draft, name: &str) {
  clear(&mut draft.tags, name);
}
