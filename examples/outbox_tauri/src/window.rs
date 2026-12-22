//! Serve the two local documents in one window. Links in notes open in the
//! system browser and can never navigate the window that holds reader access.

use std::{borrow::Cow, sync::Arc};

use outbox::App;
use tauri::{
  Manager, Url, WebviewUrl, WebviewWindowBuilder,
  http::{Response, header},
  webview::{NewWindowResponse, PageLoadEvent},
};

use crate::snapshots::Snapshots;

fn local_page(url: &Url) -> bool {
  let origin = matches!(
    (url.scheme(), url.host_str()),
    ("tauri", Some("localhost")) | ("http" | "https", Some("tauri.localhost"))
  );
  origin
    && url.port().is_none()
    && url.username().is_empty()
    && url.password().is_none()
    && matches!(url.path(), "/" | "/index.html")
}

fn external_link(url: &Url) -> bool {
  matches!(url.scheme(), "http" | "https")
    && url.has_host()
    && url.username().is_empty()
    && url.password().is_none()
    && url.host_str() != Some("tauri.localhost")
}

fn resource(path: &str, response: &mut Response<Cow<'static, [u8]>>, signed_in: bool) {
  match path {
    // Serve the same entry point on sign-in, sign-out and reload. Only the
    // pairing page needs WebSocket access to the user's remote signer.
    "/" | "/index.html" if !signed_in => {
      *response.body_mut() = Cow::Borrowed(include_bytes!("../../outbox_feed/web/login.html"));
      let csp = response.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .expect("ASCII app policy")
        .replace("connect-src ", "connect-src wss: ");
      response.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        csp.parse().expect("static signer policy"),
      );
    }
    "/reader.js" => *response.body_mut() = Cow::Borrowed(include_bytes!("../reader.js")),
    _ => {}
  }
  response.headers_mut().insert(
    header::CACHE_CONTROL,
    header::HeaderValue::from_static("no-store"),
  );
}

pub fn create(app: &tauri::App) -> tauri::Result<()> {
  let reader = app.state::<Arc<App>>().inner().clone();
  let mut window = WebviewWindowBuilder::new(app, "main", WebviewUrl::App("index.html".into()));
  // The explicit offline check exercises a real isolated WebView. It never
  // touches a reader's saved notes or contacts a public relay.
  if let Some(network) = &reader.fixture {
    let key =
      rustic_applesauce::helpers::npub_encode(&network.source.pubkey).expect("valid sample key");
    window = window
      .visible(false)
      .focused(false)
      .incognito(true)
      .initialization_script(include_str!("../check.js").replace("$NPUB", &key))
      .on_document_title_changed(|window, title| {
        if title == "Outbox check passed" {
          println!(
            "Verified native sign-in, relay history, bookmarks, live controls and sign-out."
          );
          window.app_handle().exit(0);
        }
      });
    let handle = app.handle().clone();
    tauri::async_runtime::spawn(async move {
      tokio::time::sleep(std::time::Duration::from_secs(30)).await;
      eprintln!("Timed out waiting for the Outbox WebView.");
      handle.exit(1);
    });
  }
  window
    .title("Outbox")
    .inner_size(1190., 842.)
    .min_inner_size(400., 550.)
    .prevent_overflow()
    .center()
    .on_navigation(local_page)
    .on_new_window(|url, _| {
      if external_link(&url) {
        let _ = tauri_plugin_opener::open_url(url.as_str(), None::<&str>);
      }
      NewWindowResponse::Deny
    })
    .on_web_resource_request(move |request, response| {
      resource(request.uri().path(), response, reader.is_signed_in());
    })
    .on_page_load(|window, event| {
      if matches!(event.event(), PageLoadEvent::Started) {
        window.state::<Snapshots>().close();
      }
      if let Some(item) = window.app_handle().menu().and_then(|menu| menu.get("go"))
        && let Some(go) = item.as_submenu()
      {
        let _ = go.set_enabled(window.state::<Arc<App>>().is_signed_in());
      }
    })
    .build()?;
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn only_the_embedded_entry_point_can_navigate() {
    for link in [
      "tauri://localhost/",
      "tauri://localhost/index.html#feed",
      "http://tauri.localhost/#people",
      "https://tauri.localhost/#saved",
    ] {
      let url = Url::parse(link).unwrap();
      assert!(local_page(&url));
      assert!(!external_link(&url));
    }
    for link in [
      "tauri://localhost:80/",
      "tauri://other/",
      "tauri://localhost/login.html",
      "tauri://localhost/reader.js",
      "https://tauri.localhost:3020/",
      "https://name@tauri.localhost/",
      "http://:pw@tauri.localhost/",
      "file:///etc/hosts",
      "javascript:void(0)",
      "data:text/html,test",
      "bunker://secret",
    ] {
      let url = Url::parse(link).unwrap();
      assert!(!local_page(&url));
      assert!(!external_link(&url));
    }
    for link in ["https://example.org", "http://example.org/#post"] {
      let url = Url::parse(link).unwrap();
      assert!(!local_page(&url));
      assert!(external_link(&url));
    }
  }

  #[test]
  fn only_the_sign_in_document_can_open_signer_sockets() {
    let csp = "connect-src 'self' ipc:; img-src 'self'";
    let mut response = Response::builder()
      .header(header::CONTENT_SECURITY_POLICY, csp)
      .body(Cow::Borrowed(b"feed".as_slice()))
      .unwrap();
    resource("/", &mut response, true);
    assert_eq!(response.headers()[header::CONTENT_SECURITY_POLICY], csp);
    assert_eq!(response.body().as_ref(), b"feed");
    resource("/index.html", &mut response, false);
    assert_eq!(
      response.headers()[header::CONTENT_SECURITY_POLICY],
      "connect-src wss: 'self' ipc:; img-src 'self'"
    );
    assert!(
      std::str::from_utf8(response.body())
        .unwrap()
        .contains("/login.js")
    );
    resource("/reader.js", &mut response, false);
    assert_eq!(response.body().as_ref(), include_bytes!("../reader.js"));
  }
}
