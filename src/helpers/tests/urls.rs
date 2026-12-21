use super::*;

#[test]
fn url_conversion_handles_special_schemes_authorities_and_missing_protocols() {
  assert_eq!(
    ensure_protocol("example.com", "https:"),
    "https://example.com"
  );
  assert_eq!(ensure_protocol("ws://x.com", "https:"), "ws://x.com");
  for (input, ws, http) in [
    ("example.com", "wss://example.com/", "http://example.com/"),
    (
      "example.com/path",
      "wss://example.com/path",
      "http://example.com/path",
    ),
    (
      "ws://example.com",
      "ws://example.com/",
      "http://example.com/",
    ),
    (
      "wss://example.com/path",
      "wss://example.com/path",
      "https://example.com/path",
    ),
    (
      "http://example.com:8080",
      "ws://example.com:8080/",
      "http://example.com:8080/",
    ),
    (
      "https://example.com:8080",
      "wss://example.com:8080/",
      "https://example.com:8080/",
    ),
    (
      "http://example.com/path?query=1#fragment",
      "ws://example.com/path?query=1#fragment",
      "http://example.com/path?query=1#fragment",
    ),
    (
      "https://user:pass@example.com/",
      "wss://user:pass@example.com/",
      "https://user:pass@example.com/",
    ),
    ("http://[::1]/", "ws://[::1]/", "http://[::1]/"),
    (
      "https://[::1]:8443/path",
      "wss://[::1]:8443/path",
      "https://[::1]:8443/path",
    ),
    (
      "ftp://example.com/path",
      "wss://example.com/path",
      "https://example.com/path",
    ),
    (
      "file://example.com/path",
      "wss://example.com/path",
      "https://example.com/path",
    ),
    ("nostr:npub1abc", "nostr:npub1abc", "nostr:npub1abc"),
  ] {
    assert_eq!(ensure_web_socket_url(input).unwrap(), ws, "{input}");
    assert_eq!(ensure_http_url(input).unwrap(), http, "{input}");
  }
  assert!(ensure_websocket_url("wss://[bad").is_err());
  assert!(ensure_http_url("http://x:70000").is_err());
}

#[test]
fn normalized_urls_preserve_escaped_data_query_and_fragment_boundaries() {
  for (input, expected) in [
    ("http://example.com:80", "http://example.com/"),
    ("ws://example.com:80", "ws://example.com/"),
    ("https://example.com:443", "https://example.com/"),
    ("wss://example.com:443", "wss://example.com/"),
    ("wss://example.com:80", "wss://example.com:80/"),
    ("http://example.com:443", "http://example.com:443/"),
    ("http://example.com:8080", "http://example.com:8080/"),
    ("https://EXAMPLE.com:443/a/../b", "https://example.com/b"),
    (
      "https://example.com/a%2F%2Fb?q=//#//",
      "https://example.com/a%2F%2Fb?q=//#//",
    ),
    (
      "https://example.com//a///b?q=//#//",
      "https://example.com/a/b?q=//#//",
    ),
    ("mailto:a//b@example.com", "mailto:a//b@example.com"),
    ("file:///tmp//a", "file:///tmp/a"),
    ("custom://", "custom://"),
    (
      "https://BÜCHER.example/你好",
      "https://xn--bcher-kva.example/%E4%BD%A0%E5%A5%BD",
    ),
  ] {
    assert_eq!(normalize_url(input).unwrap(), expected, "{input}");
    assert!(is_same_url(input, expected));
  }
  assert!(normalize_url("not a url").is_err());
  assert!(get_url_hostname("bad").is_err());
  assert!(get_url_pathname("bad").is_err());
  assert!(!is_same_url("bad", "bad"));
  let input = "https://EXAMPLE.COM:443/a//b?x=3#x";
  let parsed = convert_to_url(input).unwrap();
  assert_eq!(get_url_hostname(input).unwrap(), "example.com");
  assert_eq!(get_url_pathname(input).unwrap(), "/a//b");
  assert_eq!(
    serialize_url(input).unwrap(),
    "https://example.com/a//b?x=3#x"
  );
  assert_eq!(
    normalize_url(input).unwrap(),
    "https://example.com/a/b?x=3#x"
  );
  assert_eq!(parsed.path(), "/a//b");
}

#[test]
fn filename_selection_prefers_the_path_then_decodes_the_first_query_value() {
  assert!(try_get_url_filename("bad url").is_err());
  assert_eq!(try_get_url_filename("https://example.com/").unwrap(), None);
  assert_eq!(
    try_get_url_filename("https://example.com/a.JPG")
      .unwrap()
      .as_deref(),
    Some("a.jpg")
  );
  for (input, expected) in [
    (
      "https://example.com/image.JPG?filename=wrong.mp4",
      Some("image.jpg"),
    ),
    (
      "https://example.com/?filename=hello+world%2Emp4",
      Some("hello world.mp4"),
    ),
    (
      "https://example.com/?filename=&filename=second.png",
      Some(""),
    ),
    (
      "https://example.com/?filename=one.png&filename=two.mp4",
      Some("one.png"),
    ),
    ("https://example.com/#?filename=wrong.png", None),
    ("https://example.com/?filename=%FF.png", Some("�.png")),
    ("https://example.com/a%2Fb.MP4", Some("a%2fb.mp4")),
    (
      "https://example.com/a/../?filename=image.png",
      Some("image.png"),
    ),
    ("example.com/a//b?filename=test.mp4", None),
    ("localhost:8080/a", Some("a")),
    ("[::1]/a", None),
  ] {
    assert_eq!(get_url_filename(input).as_deref(), expected, "{input}");
  }
  assert_eq!(
    IMAGE_EXT,
    [".svg", ".gif", ".png", ".jpg", ".jpeg", ".webp", ".avif"]
  );
  assert_eq!(VIDEO_EXT, [".mp4", ".mkv", ".webm", ".mov"]);
  assert_eq!(STREAM_EXT, [".m3u8"]);
  assert_eq!(AUDIO_EXT, [".mp3", ".wav", ".ogg", ".aac", ".m4a"]);
  for (extensions, check) in [
    (IMAGE_EXT, is_image_url as fn(&str) -> bool),
    (VIDEO_EXT, is_video_url),
    (AUDIO_EXT, is_audio_url),
    (STREAM_EXT, is_stream_url),
  ] {
    for extension in extensions {
      assert!(check(&format!(
        "https://example.com/content{}?ignored",
        extension.to_uppercase()
      )));
      assert!(check(&format!(
        "https://example.com/?filename=file{extension}"
      )));
      assert!(!check(&format!(
        "https://example.com/other.txt?filename=file{extension}"
      )));
      assert!(!check(&format!("bad url{extension}")));
    }
  }
}

#[test]
fn relay_hints_and_dialable_urls_apply_their_own_validation_rules() {
  for valid in [
    "wss://relay.damus.io/",
    "wss://nostrue.com",
    "ws://192.168.0.194:8080",
    "ws://localhost:4869/ws",
    "ws://localhost/testing",
    "ws://437fqnfqtcaquzvs5sd43ugznw7dsoatvtskoowgnpn6q5vqkljcrsyd.onion",
    "ws://hypr1fk4trjnhjf62r6hhkpettmvxhxx2uvkkg4u4ea44va2fvxvfkl4s82m6dy.hyper",
  ] {
    assert!(is_safe_relay_url(valid));
  }
  for invalid in [
    "",
    "bad",
    "bad wss://nostr.wine",
    "http://nostr.wine",
    "http://cache-relay.com",
    "wss://nostr.wine,wss://relayable.com",
  ] {
    assert!(!is_safe_relay_url(invalid));
  }
  for invalid in [
    "wss://nos.lol/?x=1 y",
    "wss://relay.damus.io/ wss://nos.lol/",
    "wss://relay.damus.io/\nwss://nos.lol",
    "ws://x.com/\x00",
  ] {
    assert_eq!(normalize_relay_url(invalid), Err(RelayUrlError::Whitespace));
  }
  assert_eq!(
    normalize_relay_url("javascript:alert(1)"),
    Err(RelayUrlError::Scheme)
  );
  assert_eq!(
    normalize_relay_url("wss://"),
    Err(RelayUrlError::Parse(::url::ParseError::EmptyHost))
  );
  assert_eq!(
    normalize_relay_url("  wss://relay.damus.io  ").unwrap(),
    "wss://relay.damus.io/"
  );
  let mixed = [
    "  wss://relay.damus.io  ",
    "wss://relay.damus.io/",
    "relay.damus.io",
    "nostrue.com/ws",
    "ws://localhost:4869",
    "wss://[::1]:7777",
    "nostr:npub1abc",
    "javascript:alert(1)",
    "wss://",
    "wss://",
    "wss://a.com b.com",
  ];
  assert_eq!(
    merge_relay_sets(mixed),
    [
      "wss://relay.damus.io/",
      "wss://nostrue.com/ws",
      "ws://localhost:4869/",
      "wss://[::1]:7777/"
    ]
  );
  assert!(merge_relay_sets(Vec::<String>::new()).is_empty());
  let batch = (1..=8)
    .map(|id| format!("wss://relay{id}.com/"))
    .collect::<Vec<_>>();
  assert_eq!(relay_set(batch.iter().chain(&batch)), batch);
}

#[test]
fn ascii_hosts_keep_their_literal_labels_without_redirecting_typed_urls() {
  let input = "https://xn--a@M.XN--A.Example:443/xn--a//p.JPG?x=xn--a#xn--a";
  assert!(convert_to_url(input).is_err());
  assert_eq!(get_url_hostname(input).unwrap(), "m.xn--a.example");
  assert_eq!(get_url_pathname(input).unwrap(), "/xn--a//p.JPG");
  assert!(is_image_url(input));
  assert_eq!(
    serialize_url(input).unwrap(),
    "https://xn--a@m.xn--a.example/xn--a//p.JPG?x=xn--a#xn--a"
  );
  assert_eq!(
    normalize_url(input).unwrap(),
    "https://xn--a@m.xn--a.example/xn--a/p.JPG?x=xn--a#xn--a"
  );
  assert_eq!(
    ensure_web_socket_url(input).unwrap(),
    "wss://xn--a@m.xn--a.example/xn--a//p.JPG?x=xn--a#xn--a"
  );
  assert_eq!(
    ensure_http_url("ws://xn--invalid-:7777").unwrap(),
    "http://xn--invalid-:7777/"
  );
  assert_eq!(
    normalize_relay_url("wss://xn--invalid-").unwrap(),
    "wss://xn--invalid-/"
  );
  for invalid in [
    "wss://xn--invalid-:70000",
    "wss://xn--a.3",
    "https://%FF.test",
    "https://xn--a b.invalid/",
  ] {
    assert!(normalize_url(invalid).is_err(), "{invalid}");
  }
}

#[test]
fn path_query_and_fragment_percent_escapes_remain_serialized() {
  for byte in 0..=255 {
    let source = format!("wss://example.com/a%{byte:02x}b//c?q=%{byte:02x}#%{byte:02x}");
    assert_eq!(serialize_url(&source).unwrap(), source);
    assert_eq!(
      normalize_url(&source).unwrap(),
      source.replace("b//c", "b/c")
    );
  }
  for dot in [".", "%2e", "%2E"] {
    assert_eq!(
      normalize_url(&format!("wss://example.com/a//{dot}//b")).unwrap(),
      "wss://example.com/a/b"
    );
    assert_eq!(
      normalize_url(&format!("wss://example.com/a/{dot}%2E//b")).unwrap(),
      "wss://example.com/b"
    );
  }
}

#[test]
fn url_objects_convert_without_mutating_the_inputs() {
  for input in [
    "ws://example.com",
    "ws://example.com/path",
    "wss://EXAMPLE.com:443/a//b?x=//#//",
    "custom://",
    "mailto:a//b@example.com",
    "ftp://example.com/path",
    "http://example.com/path",
    "http://[::1]/",
    "https://example.com:443/path",
    "https://example.com/?filename=NAME+1.jpg",
  ] {
    let source = convert_to_url(input).unwrap();
    let before = source.as_str().to_owned();
    let normalized: ::url::Url = source.normalize_url();
    assert_eq!(normalized.as_str(), normalize_url(input).unwrap());
    assert_eq!(
      source.ensure_http_url().as_str(),
      ensure_http_url(input).unwrap()
    );
    assert_eq!(
      source.ensure_web_socket_url().as_str(),
      ensure_web_socket_url(input).unwrap()
    );
    assert_eq!(source.get_url_filename(), get_url_filename(input));
    assert_eq!(source.as_str(), before);
  }
  let mut source = convert_to_url("wss://mutable.example/a//b").unwrap();
  let first = source.normalize_url();
  assert_eq!(source.path(), "/a//b");
  source.set_path("/c//d");
  assert_eq!(source.normalize_url().path(), "/c/d");
  assert_eq!(first.path(), "/a/b");
}

#[test]
fn relay_lists_accept_mixed_iterators_and_optional_sources_in_order() {
  let first = "wss://relay.damus.io/";
  let second = "wss://nostrue.com/";
  let third = "wss://nostr.wine/";
  let optional = [Some(first), None, Some(second), None, Some(third)];
  assert_eq!(
    merge_relay_sets(optional.into_iter().flatten()),
    [first, second, third]
  );
  let missing = [None::<&str>, None, None];
  assert!(merge_relay_sets(missing.into_iter().flatten()).is_empty());
  let nullable: Vec<Option<String>> =
    serde_json::from_value(json!([null, first, null, second])).unwrap();
  assert_eq!(
    merge_relay_sets(nullable.into_iter().flatten()),
    [first, second]
  );
  let group = indexmap::IndexSet::from([first, second]);
  let other = [third, "wss://relayable.org/"];
  assert_eq!(
    merge_relay_sets(group.into_iter().chain(other).chain(["wss://example.com/"])),
    [
      first,
      second,
      third,
      "wss://relayable.org/",
      "wss://example.com/"
    ]
  );
}

#[test]
fn relay_deduplication_keeps_the_first_valid_spelling_of_each_origin() {
  let inputs = [
    "wss://bücher.dedup.example/",
    "wss://bücher.dedup.example/",
    "WSS://EXAMPLE.com:443/",
    "wss://example.com/",
    "not a url",
    "not a url",
    "ws://localhost:8080/",
  ];
  let set = indexmap::IndexSet::from(inputs);
  assert_eq!(
    merge_relay_sets(inputs.into_iter().chain(set).chain(inputs)),
    [
      "wss://xn--bcher-kva.dedup.example/",
      "wss://example.com/",
      "ws://localhost:8080/"
    ]
  );
  assert_eq!(
    merge_relay_sets(["https://zero-constructor.example/a//b"; 100]),
    ["wss://zero-constructor.example/a/b"]
  );
}

#[test]
fn ordinary_urls_keep_ports_path_and_query_boundaries() {
  assert_eq!(
    normalize_url("WSS://RELAY.example.com:00443/a//b?x=//#//").unwrap(),
    "wss://relay.example.com/a/b?x=//#//"
  );
  assert_eq!(
    normalize_url("ws://localhost:00080").unwrap(),
    "ws://localhost/"
  );
  assert_eq!(
    normalize_url("https://example.com:00000").unwrap(),
    "https://example.com:0/"
  );
  let plain = "https://strings-only.example/a//b";
  let relay = "wss://strings-only.example/a//b";
  assert_eq!(serialize_url(plain).unwrap(), plain);
  assert_eq!(
    get_url_filename("https://strings-only.example/?filename=video%2Emp4").as_deref(),
    Some("video.mp4")
  );
  assert!(is_image_url("https://strings-only.example/image.jpg"));
  assert!(is_video_url("https://strings-only.example/video.mp4"));
  assert_eq!(ensure_web_socket_url(plain).unwrap(), relay);
  assert_eq!(ensure_http_url(relay).unwrap(), plain);
  assert_eq!(
    normalize_url("wss://bücher.constructor-fallback.example/").unwrap(),
    "wss://xn--bcher-kva.constructor-fallback.example/"
  );
}

// Keep the comparison independent of helper caches and conversion methods.
// These inputs use the same generator and native-parser oracle as the pinned
// url-native suite. Literal expected strings above cover URL parser differences.
fn native_normalize(mut url: ::url::Url) -> String {
  if !url.cannot_be_a_base() {
    let mut path = url.path().to_owned();
    while path.contains("//") {
      path = path.replace("//", "/");
    }
    url.set_path(&path);
  }
  url.into()
}

fn native_protocol(input: &str, websocket: bool) -> Result<::url::Url, ::url::ParseError> {
  let scheme = input.split_once(':').is_some_and(|(scheme, _)| {
    scheme.len() >= 2
      && scheme.as_bytes()[0].is_ascii_alphabetic()
      && scheme
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
  });
  let mut url = if scheme {
    ::url::Url::parse(input)?
  } else {
    let prefix = if websocket { "wss://" } else { "http://" };
    ::url::Url::parse(&format!("{prefix}{input}"))?
  };
  let insecure = matches!(url.scheme(), "ws" | "http");
  let next = if websocket {
    if insecure { "ws" } else { "wss" }
  } else if insecure {
    "http"
  } else {
    "https"
  };
  let _ = url.set_scheme(next);
  Ok(url)
}

fn assert_native_url(input: &str) {
  let native = ::url::Url::parse(input);
  let filename = native.as_ref().map(|u| {
    let last = u.path().split('/').next_back().unwrap();
    if last.is_empty() {
      u.query_pairs()
        .find(|(k, _)| k == "filename")
        .map(|(_, v)| v.to_lowercase())
    } else {
      Some(last.to_lowercase())
    }
  });
  assert_eq!(
    serialize_url(input).as_deref(),
    native.as_ref().map(::url::Url::as_str),
    "{input:?}"
  );
  assert_eq!(
    get_url_hostname(input).as_deref(),
    native.as_ref().map(|u| u.host_str().unwrap_or_default()),
    "{input:?}"
  );
  assert_eq!(
    get_url_pathname(input).as_deref(),
    native.as_ref().map(::url::Url::path),
    "{input:?}"
  );
  assert_eq!(
    try_get_url_filename(input).as_ref(),
    filename.as_ref().map_err(|e| *e),
    "{input:?}"
  );
  assert_eq!(
    normalize_url(input),
    native.clone().map(native_normalize),
    "{input:?}"
  );
  assert_eq!(
    ensure_web_socket_url(input),
    native_protocol(input, true).map(String::from),
    "{input:?}"
  );
  assert_eq!(
    ensure_http_url(input),
    native_protocol(input, false).map(String::from),
    "{input:?}"
  );
  let trimmed = input.trim();
  let relay = if trimmed
    .chars()
    .any(|c| c.is_ascii_control() || c.is_whitespace())
  {
    Err(RelayUrlError::Whitespace)
  } else {
    native_protocol(trimmed, true)
      .map_err(RelayUrlError::Parse)
      .and_then(|u| {
        if matches!(u.scheme(), "ws" | "wss") && u.host().is_some() {
          Ok(native_normalize(u))
        } else {
          Err(RelayUrlError::Scheme)
        }
      })
  };
  assert_eq!(normalize_relay_url(input), relay, "{input:?}");
  let name = filename.unwrap_or_default().unwrap_or_default();
  for (extensions, result) in [
    (IMAGE_EXT, is_image_url(input)),
    (VIDEO_EXT, is_video_url(input)),
    (AUDIO_EXT, is_audio_url(input)),
    (STREAM_EXT, is_stream_url(input)),
  ] {
    assert_eq!(
      result,
      extensions.iter().any(|suffix| name.ends_with(suffix)),
      "{input:?}"
    );
  }
}

#[test]
fn unusual_schemes_whitespace_and_authorities_follow_native_parsing() {
  for input in [
    "",
    "not a url",
    " relay.example.com ",
    " wss://EXAMPLE.com/a//b ",
    "\0wss://example.com/\0",
    "wss:example.com",
    "wss:/example.com",
    "wss:////example.com//a",
    "wss:\\example.com\\a",
    "w\nss://example.com/",
    "wss://example.com/ wss://other.com/",
    "wss://user@@example.com/",
    "wss://user:p%40ss@example.com//a",
    "wss://example.com:000000000443/",
    "wss://example.com/#",
    "mailto:a//b@example.com",
    "data:text/plain,a//b",
    "nostr:abc",
    "javascript:alert(1)",
    "file:///tmp//a",
    "file://localhost/C:/a/../b",
    "custom://",
    "custom:///",
    "custom:a//b",
  ] {
    assert_native_url(input);
  }
}

#[test]
fn every_ascii_character_is_compared_in_each_url_component() {
  for ch in '\0'..='\x7f' {
    for input in [
      format!("wss://a{ch}b.example/"),
      format!("wss://example.com:4{ch}3/"),
      format!("wss://example.com/a{ch}b//c"),
      format!("wss://example.com/?a{ch}b"),
      format!("wss://example.com/#a{ch}b"),
    ] {
      assert_native_url(&input);
    }
  }
}

#[test]
fn seeded_url_mutations_preserve_native_parser_behavior() {
  let mut seed = 0x12345678_u32;
  let mut random = |max: usize| {
    seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
    seed as usize % max
  };
  let choices: Vec<char> = "abcXYZ012.-_%:/\\?#@[]\t\n '\"é".chars().collect();
  for _ in 0..5000 {
    let mut text: Vec<char> = "wss://relay.example.com:443/a//b?x=1#two".chars().collect();
    for _ in 0..1 + random(4) {
      let offset = random(text.len() + 1);
      let value = choices[random(choices.len())];
      if random(2) == 1 && offset < text.len() {
        text[offset] = value;
      } else {
        text.insert(offset, value);
      }
    }
    assert_native_url(&text.into_iter().collect::<String>());
  }
}
