use super::*;
use crate::{
  check::{until, views},
  fixture, sample,
};
use reqwest::{Client, Response};
use rustic_applesauce::helpers::{ProfilePointer, nprofile_encode, npub_encode};
use serde_json::{Value, json};
use tokio::time::timeout;

struct Browser {
  client: Client,
  url: String,
}

impl Browser {
  async fn get(&self, path: &str) -> Response {
    self
      .client
      .get(format!("{}{path}", self.url))
      .send()
      .await
      .unwrap()
      .error_for_status()
      .unwrap()
  }

  async fn post(&self, api: &str, body: &Value) -> StatusCode {
    self
      .client
      .post(format!("{}/api/{api}", self.url))
      .header(header::ORIGIN, &self.url)
      .json(body)
      .send()
      .await
      .unwrap()
      .status()
  }
}

async fn with_server(app: Arc<App>, test: impl AsyncFnOnce(Browser)) {
  let server = serve(app, 0).await.unwrap();
  let browser = Browser {
    client: Client::builder().no_proxy().build().unwrap(),
    url: server.url.clone(),
  };
  timeout(Duration::from_secs(15), test(browser))
    .await
    .unwrap();
}

fn local(fixture: fixture::Fixture) -> Arc<App> {
  let npub = npub_encode(&fixture.source.pubkey).unwrap();
  App::new(Some(fixture), Some(&npub), vec![]).unwrap()
}

#[tokio::test]
async fn portraits_only_resolve_profiles_visible_to_the_current_reader() {
  use crate::model::Person;

  let owner = "11".repeat(32);
  let follow = "22".repeat(32);
  let missing = "33".repeat(32);
  let blocked = "44".repeat(32);
  let npub = npub_encode(&owner).unwrap();
  let app = App::new(None, Some(&npub), vec![]).unwrap();
  let reader = app.current.borrow().clone().unwrap();
  let url = "https://avatars.example.org/portrait.png";
  reader.avatars.seed(url, vec![1, 2, 3]);
  reader.snapshots.send_modify(|snapshot| {
    snapshot.owner = Person {
      pubkey: owner.clone(),
      picture: Some(url.to_owned()),
      ..Default::default()
    };
    snapshot.people = vec![
      Person {
        pubkey: follow.clone(),
        picture: Some(url.to_owned()),
        ..Default::default()
      },
      Person {
        pubkey: missing.clone(),
        ..Default::default()
      },
      Person {
        pubkey: blocked.clone(),
        picture: Some("https://127.0.0.1/private".into()),
        ..Default::default()
      },
    ];
  });
  with_server(app.clone(), async |browser| {
    let request = |key: &str| {
      browser
        .client
        .get(format!("{}/api/avatar/{key}", browser.url))
    };
    for key in [&owner, &follow] {
      let response = request(key)
        .header("sec-fetch-site", "same-origin")
        .send()
        .await
        .unwrap();
      assert_eq!(response.status(), StatusCode::OK);
      assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
      assert_eq!(response.text().await.unwrap(), "data:image/png;base64,AQID");
    }
    let foreign = request(&owner).header("sec-fetch-site", "cross-site");
    assert_eq!(
      foreign.send().await.unwrap().status(),
      StatusCode::FORBIDDEN
    );
    for unknown in [
      missing.as_str(),
      blocked.as_str(),
      "other",
      "https%3A%2F%2Favatars.example.org",
    ] {
      assert_eq!(
        request(unknown).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
      );
    }
    assert_eq!(reader.snapshots.receiver_count(), 0);
    assert_eq!(
      browser.post("logout", &json!({})).await,
      StatusCode::NO_CONTENT
    );
    assert_eq!(
      request(&owner).send().await.unwrap().status(),
      StatusCode::NOT_FOUND
    );
  })
  .await;
}

#[tokio::test]
async fn embedded_assets_are_same_origin_and_static_reads_create_no_relay_demand() {
  let app = local(fixture::start().await.unwrap());
  with_server(app.clone(), async |browser| {
    for (path, mime) in [
      ("/", "text/html"),
      ("/app.js", "text/javascript"),
      ("/login.js", "text/javascript"),
      ("/login.css", "text/css"),
      ("/sigport.mjs", "text/javascript"),
      ("/panels.js", "text/javascript"),
      ("/view.js", "text/javascript"),
      ("/icons.js", "text/javascript"),
      ("/styles.css", "text/css"),
      ("/images/lake.webp", "image/webp"),
      ("/images/studio.webp", "image/webp"),
      ("/images/people.webp", "image/webp"),
      ("/api/state", "application/json"),
    ] {
      let response = browser.get(path).await;
      let headers = response.headers();
      assert!(
        headers[header::CONTENT_TYPE]
          .to_str()
          .unwrap()
          .starts_with(mime)
      );
      assert_eq!(headers[header::CONTENT_SECURITY_POLICY], web::POLICY);
      assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
      assert_eq!(headers[header::CACHE_CONTROL], "no-store");
      assert!(!response.bytes().await.unwrap().is_empty());
    }
    let request = browser
      .client
      .get(&browser.url)
      .header(header::HOST, "other.test");
    assert_eq!(
      request.send().await.unwrap().status(),
      StatusCode::FORBIDDEN
    );
    for origin in [None, Some("https://other.test")] {
      let mut request = browser.client.post(format!("{}/api/profile", browser.url));
      if let Some(origin) = origin {
        request = request.header(header::ORIGIN, origin);
      }
      let response = request.json(&json!({"key":null})).send().await.unwrap();
      assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(
      app
        .current
        .borrow()
        .as_ref()
        .unwrap()
        .snapshots
        .receiver_count(),
      0
    );
    app.fixture.as_ref().unwrap().idle().await;
  })
  .await;
}

#[tokio::test]
async fn bad_settings_do_not_change_limits_or_admit_arbitrary_relays() {
  let app = local(fixture::start().await.unwrap());
  with_server(app.clone(), async |browser| {
    let source = &app.fixture.as_ref().unwrap().source;
    let initial = Settings::new(source);
    let fallback = &source.allowed[0];
    for (name, value) in [
      ("max_per_author", json!(5)),
      ("max_connections", json!(0)),
      ("days", json!(8)),
      ("fallbacks", json!([fallback, fallback])),
      ("fallbacks", json!(["wss://unlisted.example/"])),
    ] {
      let mut settings = json!(initial);
      settings[name] = value;
      assert_eq!(
        browser.post("settings", &settings).await,
        StatusCode::BAD_REQUEST
      );
    }
    assert_eq!(
      *app.current.borrow().as_ref().unwrap().settings.borrow(),
      initial
    );
    assert_eq!(
      browser.post("profile", &json!({"unknown":1})).await,
      StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
      browser
        .post("profile", &json!({"key":"a".repeat(8192)}))
        .await,
      StatusCode::PAYLOAD_TOO_LARGE
    );
    for key in ["nsec1secret", "npub1badchecksum"] {
      assert_eq!(
        browser.post("profile", &json!({"key":key})).await,
        StatusCode::BAD_REQUEST
      );
    }
  })
  .await;
}

#[tokio::test]
async fn read_only_accepts_only_public_npubs_and_uses_operator_relays() {
  let key = "a2".repeat(32);
  let profile = ProfilePointer {
    pubkey: key.clone(),
    relays: vec!["wss://unlisted.example/".into()],
  };
  let npub = npub_encode(&key).unwrap();
  let options = vec!["wss://OTHER.example".into(), "wss://other.example/".into()];
  let app = App::new(None, Some(&npub), options).unwrap();
  assert_eq!(app.current.borrow().as_ref().unwrap().source.pubkey, key);
  with_server(app, async |browser| {
    for input in [&key, &nprofile_encode(&profile).unwrap()] {
      assert_eq!(
        browser.post("profile", &json!({"key":input})).await,
        StatusCode::BAD_REQUEST
      );
    }
    assert_eq!(
      browser
        .post("profile", &json!({"key":format!("nostr:{npub}")}))
        .await,
      StatusCode::NO_CONTENT
    );
    let view: Value = browser.get("/api/state").await.json().await.unwrap();
    assert_eq!(view["pubkey"], key);
    assert_eq!(view["demo"], false);
    assert_eq!(view["access"], "read-only");
    let relays = view["allowed"].as_array().unwrap();
    assert!(!relays.contains(&json!(profile.relays[0])));
    assert_eq!(
      relays
        .iter()
        .filter(|url| *url == "wss://other.example/")
        .count(),
      1
    );
  })
  .await;
  for url in [
    "wss://host with spaces",
    "ws://localhost",
    "wss://user@other.example",
    "wss://other.example/?token=key",
  ] {
    assert!(public_relays(vec![url.to_owned()]).is_err());
  }
  assert!(App::new(None, None, vec!["invalid".into()]).is_err());
  assert!(App::new(None, Some("nsec1secret"), vec![]).is_err());
}

#[tokio::test]
async fn tabs_share_one_feed_and_reconnect_with_history_after_the_last_reader_leaves() {
  let app = local(fixture::start().await.unwrap());
  with_server(app.clone(), async |browser| {
    let response = browser.get("/api/events").await;
    assert_eq!(
      response.headers()[header::CONTENT_TYPE],
      "text/event-stream"
    );
    let mut tab = views(response);
    let populated = |v: &Value| v["feed"]["notes"][0]["content"] == sample::POSTS[0].2;
    let mut view = until(&mut tab, populated).await;
    let mut other = views(browser.get("/api/events").await);
    assert_eq!(until(&mut other, populated).await["pubkey"], view["pubkey"]);
    view["settings"]["days"] = 7.into();
    assert_eq!(
      browser.post("settings", &view["settings"]).await,
      StatusCode::NO_CONTENT
    );
    until(&mut other, |v| {
      v["feed"]["notes"].as_array().unwrap().len() == sample::POSTS.len()
    })
    .await;
    drop(other);

    let former = app.current.borrow().clone().unwrap();
    assert_eq!(
      browser.post("retry", &json!({})).await,
      StatusCode::NO_CONTENT
    );
    former.snapshots.closed().await;
    until(&mut tab, |v| populated(v) && v["settings"]["days"] == 7).await;
    drop(tab);
    let reader = app.current.borrow().clone().unwrap();
    reader.snapshots.closed().await;
    app.fixture.as_ref().unwrap().idle().await;
    app.fixture.as_ref().unwrap().post().await;
    let mut returning = views(browser.get("/api/events").await);
    until(&mut returning, |v| {
      v["feed"]["notes"][0]["content"] == sample::LIVE[0].1
    })
    .await;
  })
  .await;
}

#[tokio::test]
async fn missing_follows_are_reported_to_the_browser() {
  let mut network = fixture::start().await.unwrap();
  network.source.pubkey = "00".repeat(32);
  with_server(local(network), async |browser| {
    let mut stream = views(browser.get("/api/events").await);
    let view = until(&mut stream, |v| v["feed"]["error"].is_string()).await;
    assert_eq!(view["feed"]["loading"], false);
    assert!(
      view["feed"]["error"]
        .as_str()
        .unwrap()
        .contains("follow list")
    );
  })
  .await;
}
#[tokio::test]
async fn a_disconnected_first_tab_does_not_consume_the_next_tabs_demand() {
  let app = local(fixture::start().await.unwrap());
  // The TCP client can leave after subscribing but before the driver wakes.
  app.opened.notify_one();
  let server = serve(app.clone(), 0).await.unwrap();
  tokio::task::yield_now().await;
  assert_eq!(
    app
      .current
      .borrow()
      .as_ref()
      .unwrap()
      .snapshots
      .receiver_count(),
    0
  );
  let browser = Browser {
    client: Client::builder().no_proxy().build().unwrap(),
    url: server.url.clone(),
  };
  let mut stream = views(browser.get("/api/events").await);
  // The deadline includes the 91 seconds advanced on the paused clock below.
  timeout(Duration::from_secs(101), async {
    until(&mut stream, |state| {
      state["feed"]["notes"][0]["content"] == sample::POSTS[0].2
    })
    .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(91)).await;
    tokio::time::resume();
    let live = until(&mut stream, |state| {
      state["feed"]["notes"][0]["content"] == sample::LIVE[0].1
    })
    .await;
    assert!(live["feed"]["notes"][0]["relays"][0].is_string());
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn the_reader_starts_signed_out_and_logout_stops_every_tab() {
  let fixture = fixture::start().await.unwrap();
  let npub = npub_encode(&fixture.source.pubkey).unwrap();
  let initial = Settings::new(&fixture.source);
  let app = App::new(Some(fixture), None, vec![]).unwrap();
  with_server(app.clone(), async |browser| {
    let page = browser.get("/").await;
    assert_eq!(
      page.headers()[header::CONTENT_SECURITY_POLICY],
      web::LOGIN_POLICY
    );
    assert!(page.text().await.unwrap().contains("/login.js"));
    assert_eq!(
      browser
        .get("/api/state")
        .await
        .json::<Value>()
        .await
        .unwrap(),
      Value::Null
    );
    assert_eq!(
      browser.post("settings", &json!(initial)).await,
      StatusCode::UNAUTHORIZED
    );
    assert_eq!(
      browser.post("retry", &json!({})).await,
      StatusCode::UNAUTHORIZED
    );
    let mut tab = views(browser.get("/api/events").await);
    until(&mut tab, Value::is_null).await;
    assert_eq!(
      browser.post("profile", &json!({"key":npub})).await,
      StatusCode::NO_CONTENT
    );
    until(&mut tab, |v| v["feed"]["notes"][0].is_object()).await;
    assert!(
      browser
        .get("/")
        .await
        .text()
        .await
        .unwrap()
        .contains("/app.js")
    );
    let reader = app.current.borrow().clone().unwrap();
    assert_eq!(
      browser.post("logout", &json!({})).await,
      StatusCode::NO_CONTENT
    );
    until(&mut tab, Value::is_null).await;
    reader.snapshots.closed().await;
    app.fixture.as_ref().unwrap().idle().await;
  })
  .await;
}

#[tokio::test]
async fn a_remote_session_requires_a_signed_loopback_request_and_cannot_replay_it() {
  use base64::{Engine as _, engine::general_purpose::STANDARD};
  use rustic_applesauce::{
    EventTemplate,
    signers::{PrivateKeySigner, Signer},
  };
  use std::time::{SystemTime, UNIX_EPOCH};

  with_server(App::new(None, None, vec![]).unwrap(), async |browser| {
    let signer = PrivateKeySigner::new();
    let request = |path: &str| {
      browser
        .client
        .post(format!("{}/api/{path}", browser.url))
        .header(header::ORIGIN, &browser.url)
    };
    for login in [request("login?x"), request("login").body("body")] {
      assert_eq!(
        login.send().await.unwrap().status(),
        StatusCode::BAD_REQUEST
      );
    }
    assert_eq!(
      request("login").send().await.unwrap().status(),
      StatusCode::UNAUTHORIZED
    );
    let malformed = request("login")
      .header(header::AUTHORIZATION, [0xff].as_slice())
      .send()
      .await
      .unwrap();
    assert_eq!(malformed.status(), StatusCode::UNAUTHORIZED);
    for clear in [false, true] {
      let nonce = request("challenge")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
      let proof = signer
        .sign_event(EventTemplate {
          kind: 27_235,
          created_at: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
          content: String::new(),
          tags: vec![
            vec!["u".into(), format!("{}/api/login", browser.url)],
            vec!["method".into(), "POST".into()],
            vec!["challenge".into(), nonce],
          ],
        })
        .await
        .unwrap();
      let auth = format!(
        "Nostr {}",
        STANDARD.encode(serde_json::to_vec(&proof).unwrap())
      );
      let submit = || request("login").header(header::AUTHORIZATION, &auth).send();
      if !clear {
        assert_eq!(submit().await.unwrap().status(), StatusCode::NO_CONTENT);
        let view = browser
          .get("/api/state")
          .await
          .json::<Value>()
          .await
          .unwrap();
        assert_eq!(view["access"], "remote");
        assert_eq!(view["pubkey"], signer.public_key());
      }
      assert_eq!(
        request("logout").send().await.unwrap().status(),
        StatusCode::NO_CONTENT
      );
      assert_eq!(submit().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    }
  })
  .await;
}
