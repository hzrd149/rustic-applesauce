use super::*;
use crate::common::helpers::NostrWebTokenClaims;
use indexmap::IndexMap;
use op::nostr_web_token as token;
pub use token::{ClaimText, ClaimValue};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NostrWebTokenOptions {
  pub issuer: Option<String>,
  pub subject: Option<String>,
  pub audiences: Vec<String>,
  pub issued_at: Option<u64>,
  pub expiration: Option<u64>,
  pub not_before: Option<u64>,
  pub claims: IndexMap<String, Vec<String>>,
}

impl From<NostrWebTokenClaims> for NostrWebTokenOptions {
  fn from(value: NostrWebTokenClaims) -> Self {
    Self {
      issuer: Some(value.issuer),
      subject: Some(value.subject),
      audiences: value.audiences,
      issued_at: Some(value.issued_at),
      expiration: value.expiration,
      not_before: value.not_before,
      claims: value.claims.into_iter().collect(),
    }
  }
}

pub type NostrWebTokenFactory = EventFactory<Kind<27519>>;
impl NostrWebTokenFactory {
  pub fn create(claims: impl Into<Option<NostrWebTokenOptions>>) -> Self {
    let mut factory = Self::blank().with_expiration_tag("exp");
    if let Some(options) = claims.into() {
      factory = factory
        .issuer(options.issuer.as_deref())
        .subject(options.subject.as_deref())
        .audiences(options.audiences)
        .issued_at(options.issued_at)
        .expiration(options.expiration)
        .not_before(options.not_before);
      for (name, values) in options.claims {
        factory = factory.clear_claim(&name);
        for value in values {
          factory = factory.add_claim(&name, value, false);
        }
      }
    }
    factory
  }
  pub fn modify(event: &Event) -> Outcome<Self> {
    Ok(edit(event, event.kind == 27519)?.with_expiration_tag("exp"))
  }
  pub fn issuer<'a>(self, value: impl Into<Option<&'a str>>) -> Self {
    let value = value.into().map(str::to_owned);
    self.transform(move |draft| token::set_issuer(draft, value.as_deref()))
  }
  pub fn subject<'a>(self, value: impl Into<Option<&'a str>>) -> Self {
    let value = value.into().map(str::to_owned);
    self.transform(move |draft| token::set_subject(draft, value.as_deref()))
  }
  pub fn audiences(self, values: Vec<String>) -> Self {
    self.transform(move |draft| token::set_audiences(draft, &values))
  }
  pub fn add_audience(self, value: impl Into<String>, replace: bool) -> Self {
    let value = value.into();
    self.transform(move |draft| token::add_audience(draft, &value, replace))
  }
  strings!(remove_audience=>token::remove_audience,clear_claim=>token::clear_claim);
  resets!(clear_audiences=>token::clear_audiences);
  pub fn issued_at(self, value: impl Into<Option<u64>>) -> Self {
    let value = value.into();
    self.transform(move |draft| token::set_issued_at(draft, value))
  }
  pub fn not_before(self, value: impl Into<Option<u64>>) -> Self {
    let value = value.into();
    self.transform(move |draft| token::set_not_before(draft, value))
  }
  pub fn claim(self, name: &str, value: impl Into<ClaimValue>) -> Self {
    let (name, value) = (name.to_owned(), value.into());
    self.transform(move |draft| token::set_claim(draft, &name, value.clone()))
  }
  pub fn add_claim(self, name: &str, value: impl Into<ClaimText>, replace: bool) -> Self {
    let (name, value) = (name.to_owned(), value.into());
    self.transform(move |draft| token::add_claim(draft, &name, value.clone(), replace))
  }
  pub fn remove_claim(self, name: &str, value: impl Into<ClaimValue>) -> Self {
    let (name, value) = (name.to_owned(), value.into());
    self.transform(move |draft| token::remove_claim(draft, &name, value.clone()))
  }
  pub fn message(self, content: impl Into<String>) -> Self {
    self.content(content)
  }
}
