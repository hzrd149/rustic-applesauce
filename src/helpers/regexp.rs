use regex::{Captures, Match, Regex};
use std::sync::LazyLock;

#[derive(Clone, Copy)]
enum Boundary {
  Any,
  Token,
  Hashtag,
}

#[derive(Clone, Copy)]
pub struct Pattern {
  regex: &'static LazyLock<Regex>,
  boundary: Boundary,
}

macro_rules! pattern {
  ($source:expr) => {{
    static RE: LazyLock<Regex> =
      LazyLock::new(|| Regex::new($source).expect("constant expression"));
    Pattern {
      regex: &RE,
      boundary: Boundary::Any,
    }
  }};
}

macro_rules! url_pattern {
  ($scheme:literal) => {
    pattern!(concat!(
      $scheme,
      r"://((?:(?:[0-9]{1,3}\.){3}[0-9]{1,3}|localhost|[a-zA-Z0-9.\-]+\.[a-zA-Z]+)(?::[0-9]+)?)",
      r"([/?#][\p{L}\p{N}\p{M}&./?=#\-@%+_,:!~*]*)?"
    ))
  };
}

// ECMAScript whitespace includes the BOM and excludes NEXT LINE.
pub(crate) fn space(c: char) -> bool {
  (c.is_whitespace() && c != '\u{85}') || c == '\u{feff}'
}

fn valid_hashtag(prefix: &str, suffix: &str) -> bool {
  static BEFORE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\p{L}#/]$").expect("hashtag prefix"));
  static AFTER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^[\p{Pe}\p{Pi}\p{Pf}.,!?;:'"*…]*(?:[\s\u{feff}。、，！？：；\p{Extended_Pictographic}\p{Regional_Indicator}--\u{85}]|$)"#)
      .expect("hashtag suffix")
  });
  // Rust's regex engine deliberately omits look-around. Test the surrounding
  // characters separately so they remain available for adjacent tokens.
  !BEFORE.is_match(prefix) && !prefix.ends_with("](") && AFTER.is_match(suffix)
}

pub(crate) struct Scan<'a> {
  input: &'a str,
  previous_hash: usize,
  in_url: bool,
}

impl<'a> Scan<'a> {
  pub(crate) fn new(input: &'a str) -> Self {
    Self {
      input,
      previous_hash: 0,
      in_url: false,
    }
  }

  fn accepts(&mut self, pattern: Pattern, matched: Match<'_>) -> bool {
    let prefix = &self.input[..matched.start()];
    match pattern.boundary {
      Boundary::Any => true,
      Boundary::Token => {
        prefix.is_empty() || prefix.strip_suffix('(').unwrap_or(prefix).ends_with(space)
      }
      Boundary::Hashtag => {
        // A run like "#東京。#大阪。…" has no spaces. Rescanning the full
        // prefix at every # makes URL-fragment detection quadratic.
        let segment = &prefix[self.previous_hash..];
        self.previous_hash = matched.start();
        self.in_url = match segment.rsplit_once(space) {
          Some((_, tail)) => tail.contains("://"),
          None => self.in_url || segment.contains("://"),
        };
        !self.in_url && valid_hashtag(prefix, &self.input[matched.end()..])
      }
    }
  }

  pub(crate) fn captures_at(&mut self, pattern: Pattern, mut pos: usize) -> Option<Captures<'a>> {
    if !self.input.is_char_boundary(pos) {
      return None;
    }
    if pos < self.previous_hash {
      *self = Self::new(self.input);
    }
    loop {
      let caps = pattern.regex.captures_at(self.input, pos)?;
      let matched = caps.get(0).expect("complete match");
      if self.accepts(pattern, matched) {
        return Some(caps);
      }
      pos = matched.end();
    }
  }
}

impl Pattern {
  pub fn captures_iter(self, text: &str) -> impl Iterator<Item = Captures<'_>> {
    let mut scan = Scan::new(text);
    self
      .regex
      .captures_iter(text)
      .filter(move |caps| scan.accepts(self, caps.get(0).expect("complete match")))
  }

  pub fn find_iter(self, text: &str) -> impl Iterator<Item = Match<'_>> {
    let mut scan = Scan::new(text);
    self
      .regex
      .find_iter(text)
      .filter(move |m| scan.accepts(self, *m))
  }

  pub fn is_match(self, text: &str) -> bool {
    self.find_iter(text).next().is_some()
  }

  pub fn captures_at(self, text: &str, pos: usize) -> Option<Captures<'_>> {
    Scan::new(text).captures_at(self, pos)
  }
}

pub struct Expressions;

impl Expressions {
  pub const URL: Pattern = url_pattern!(r"(?:https?|wss?|ircs?|s?ftp)");
  pub const LINK: Pattern = url_pattern!(r"https?");
  pub const CASHU: Pattern =
    pattern!(r"(?i-u:(?:cashu:/{0,2})?(cashu[ab][A-Za-z0-9_\-]{100,}={0,3}))");
  pub const NOSTR_LINK: Pattern = pattern!(
    r"(?i-u:(?:nostr:)?((npub|note|nprofile|nevent|naddr)1[qpzry9x8gf2tvdw0s3jn54khce6mua7l]{58,}))"
  );
  pub const EMOJI: Pattern = pattern!(r":([a-zA-Z0-9_\-]+):");
  pub const HASHTAG: Pattern = Pattern {
    boundary: Boundary::Hashtag,
    ..pattern!(r"#([\p{L}\p{N}\p{M}]+)")
  };
  pub const LIGHTNING: Pattern = pattern!(r"(?i-u:(?:lightning:)?(lnbc[A-Za-z0-9]+))");
  pub const BLOSSOM: Pattern =
    pattern!(r"blossom:([0-9a-f]{64})\.([a-zA-Z0-9]+)(\?[^\s\u{feff}--\u{85}]*)?");
}

pub struct Tokens;

impl Tokens {
  pub const URL: Pattern = Expressions::URL;
  pub const LINK: Pattern = Expressions::LINK;
  pub const CASHU: Pattern = Pattern {
    boundary: Boundary::Token,
    ..Expressions::CASHU
  };
  pub const NOSTR_LINK: Pattern = Pattern {
    boundary: Boundary::Token,
    ..Expressions::NOSTR_LINK
  };
  pub const EMOJI: Pattern = Expressions::EMOJI;
  pub const HASHTAG: Pattern = Expressions::HASHTAG;
  pub const LIGHTNING: Pattern = Pattern {
    boundary: Boundary::Token,
    ..Expressions::LIGHTNING
  };
  pub const BLOSSOM: Pattern = Pattern {
    boundary: Boundary::Token,
    ..Expressions::BLOSSOM
  };
}

fn values(pattern: Pattern, content: &str) -> impl Iterator<Item = &str> {
  pattern
    .captures_iter(content)
    .map(|cap| cap.get(1).expect("value capture").as_str())
}

pub fn hashtags(content: &str) -> impl Iterator<Item = &str> {
  values(Tokens::HASHTAG, content)
}

pub fn emojis(content: &str) -> impl Iterator<Item = &str> {
  values(Tokens::EMOJI, content)
}

pub fn nostr_links(content: &str) -> impl Iterator<Item = &str> {
  values(Tokens::NOSTR_LINK, content)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn hashtags_follow_unicode_word_and_punctuation_boundaries() {
    for (input, expected) in [
      (
        "#hello world #世界 #привет #नमस्ते",
        vec!["hello", "世界", "привет", "नमस्ते"],
      ),
      ("#world2023 and #nostr42", vec!["world2023", "nostr42"]),
      (
        "I love #nostr. Also #bitcoin, #zaps! (#grownostr) \"#plebs\" #日本。",
        vec!["nostr", "bitcoin", "zaps", "grownostr", "plebs", "日本"],
      ),
      (
        "#nostr🚀 **#bold** *#italic* „#foo“ ‚#bar‘ #比特币，#以太坊。#甲：#乙；",
        vec![
          "nostr",
          "bold",
          "italic",
          "foo",
          "bar",
          "比特币",
          "以太坊",
          "甲",
          "乙",
        ],
      ),
      (
        "##no word#tag #foo-bar #foo_bar #foo.bar #foo's [text](#anchor)",
        vec![],
      ),
      (
        "wss://server.example/?q=#skip ircs://host/#bad https://host-a.com/#no /#skip #ok",
        vec!["ok"],
      ),
      (
        "#ok🇫🇷 #a… #first\n#second",
        vec!["ok", "a", "first", "second"],
      ),
      (
        "#first\u{85} #second\u{feff} #third",
        vec!["second", "third"],
      ),
    ] {
      assert_eq!(hashtags(input).collect::<Vec<_>>(), expected, "{input}");
      assert_eq!(
        values(Expressions::HASHTAG, input).collect::<Vec<_>>(),
        expected
      );
    }
  }

  #[test]
  fn adjacent_hashtags_respect_the_last_url_boundary_on_forward_scans_and_rewinds() {
    let run = "#東京。#大阪。".repeat(256);
    let input = format!("https://example.com?{run} {run}#done");
    assert_eq!(hashtags(&input).count(), 513);
    assert_eq!(Tokens::HASHTAG.find_iter(&input).count(), 513);
    let mut scan = Scan::new(&input);
    let end = input.find("#done").unwrap();
    assert_eq!(&scan.captures_at(Tokens::HASHTAG, end).unwrap()[1], "done");
    assert_eq!(&scan.captures_at(Tokens::HASHTAG, 0).unwrap()[1], "東京");
  }

  #[test]
  fn links_preserve_host_path_query_and_fragment() {
    let input = "https://example.com http://example.com:3000/api https://test.org/日本?query=value#fragment https://localhost:9000 https://127.0.0.1/";
    let links = Tokens::LINK.captures_iter(input).collect::<Vec<_>>();
    assert_eq!(links.len(), 5);
    assert_eq!(&links[0][0], "https://example.com");
    assert_eq!(&links[1][1], "example.com:3000");
    assert_eq!(&links[2][2], "/日本?query=value#fragment");
    assert_eq!(links[3].get(2), None);
    assert_eq!(&links[4][1], "127.0.0.1");
    for scheme in ["https", "http", "ws", "wss", "irc", "ircs", "sftp", "ftp"] {
      let input = format!("{scheme}://example.com/path");
      assert!(Tokens::URL.is_match(&input));
      assert!(Expressions::URL.is_match(&input));
      assert_eq!(Tokens::LINK.is_match(&input), scheme.starts_with("http"));
      assert_eq!(
        Expressions::LINK.is_match(&input),
        scheme.starts_with("http")
      );
    }
  }

  #[test]
  fn tokens_suppress_links_in_urls_while_expressions_match_anywhere() {
    let suffix = "q".repeat(58);
    for kind in ["npub", "note", "nprofile", "nevent", "naddr"] {
      let encoded = format!("{kind}1{suffix}");
      let input = format!("https://{encoded}.example.com/{encoded} nostr:{encoded} ({encoded})");
      assert_eq!(Expressions::NOSTR_LINK.find_iter(&input).count(), 4);
      assert_eq!(
        nostr_links(&input).collect::<Vec<_>>(),
        [encoded.as_str(), encoded.as_str()]
      );
    }
    let input = "abc:smiling_face: and :thumbs-up: :smile123: :FOO: :bar.baz:";
    assert_eq!(Expressions::EMOJI.find_iter(input).count(), 4);
    assert_eq!(
      emojis(input).collect::<Vec<_>>(),
      ["smiling_face", "thumbs-up", "smile123", "FOO"]
    );
    let invoice = "lnbc100n1p5pj";
    let input = format!(
      "bad{invoice} \u{feff}lightning:{invoice} ({invoice}) {}",
      invoice.to_uppercase()
    );
    assert_eq!(Tokens::LIGHTNING.find_iter(&input).count(), 3);
    assert_eq!(Expressions::LIGHTNING.find_iter(&input).count(), 4);
    assert_eq!(
      &Tokens::LIGHTNING.captures_at(&input, 0).unwrap()[1],
      invoice
    );
    assert!(Tokens::LIGHTNING.captures_at("💜", 2).is_none());
    assert!(Tokens::LIGHTNING.captures_at("💜", 4).is_none());
    for version in ['A', 'B'] {
      let token = format!("cashu{version}{}", "_".repeat(100));
      for prefix in ["", "cashu:", "cashu:/", "cashu://"] {
        let input = format!("{prefix}{token}");
        assert_eq!(
          &Expressions::CASHU.captures_at(&input, 0).unwrap()[1],
          token
        );
        assert_eq!(&Tokens::CASHU.captures_at(&input, 0).unwrap()[1], token);
      }
    }
    let hash = "a".repeat(64);
    let uri = format!("blossom:{hash}.png?xs=hello");
    let captures = Tokens::BLOSSOM.captures_at(&uri, 0).unwrap();
    assert_eq!(
      (&captures[1], &captures[2], &captures[3]),
      (hash.as_str(), "png", "?xs=hello")
    );
    assert!(!Tokens::BLOSSOM.is_match(&format!("https://example.com/{uri}")));
    assert!(Expressions::BLOSSOM.is_match(&format!("https://example.com/{uri}")));
  }
}
