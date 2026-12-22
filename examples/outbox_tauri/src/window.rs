//! Serve the two local documents in one window. Links in notes open in the
//! system browser and can never navigate the window that holds reader access.

use std::{borrow::Cow, sync::Arc, time::Duration};

use outbox::App;
use tauri::{
  AppHandle, Manager, Runtime, Url, WebviewUrl, WebviewWindowBuilder,
  http::{Response, header},
  webview::{NewWindowResponse, PageLoadEvent},
};
use tokio::sync::Notify;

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

// Never create a second privileged WebView, even if the system browser
// cannot handle the link. Window placement from the caller is irrelevant.
fn links<R: Runtime, Features>(
  open: impl Fn(String, Option<&'static str>) -> Result<(), tauri_plugin_opener::Error>,
) -> impl Fn(Url, Features) -> NewWindowResponse<R> {
  move |url, _| {
    if external_link(&url) {
      let _ = open(url.into(), None);
    }
    NewWindowResponse::Deny
  }
}

fn update_navigation<R: Runtime>(app: &AppHandle<R>) -> tauri::Result<()> {
  let item = app.menu().and_then(|menu| menu.get("go"));
  let go = item.as_ref().and_then(|item| item.as_submenu());
  go.map_or(Ok(()), |go| {
    go.set_enabled(app.state::<Arc<App>>().is_signed_in())
  })
}

async fn check_status(ready: &Notify) -> i32 {
  if tokio::time::timeout(Duration::from_secs(30), ready.notified())
    .await
    .is_ok()
  {
    println!("Verified native sign-in, relay history, bookmarks, live controls and sign-out.");
    0
  } else {
    eprintln!("Timed out waiting for the Outbox WebView.");
    1
  }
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

pub fn create<R: Runtime>(app: &tauri::App<R>) -> tauri::Result<()> {
  let reader = app.state::<Arc<App>>().inner().clone();
  let main = || WebviewWindowBuilder::new(app, "main", WebviewUrl::App("index.html".into()));
  // The explicit offline check exercises a real isolated WebView. It never
  // touches a reader's saved notes or contacts a public relay.
  let window = reader.fixture.as_ref().map_or_else(main, |network| {
    let ready = Arc::new(Notify::new());
    let check = ready.clone();
    let key =
      rustic_applesauce::helpers::npub_encode(&network.source.pubkey).expect("valid sample key");
    let handle = app.handle().clone();
    tauri::async_runtime::spawn(async move {
      handle.exit(check_status(&check).await);
    });
    main()
      .visible(false)
      .focused(false)
      // The check runs entirely offscreen. Let WebKit process its timers
      // even when a CI host has no active window.
      .background_throttling(tauri::utils::config::BackgroundThrottlingPolicy::Disabled)
      .incognito(true)
      .initialization_script(include_str!("../check.js").replace("$NPUB", &key))
      .on_document_title_changed(move |_, title| {
        if title == "Outbox check passed" {
          ready.notify_one();
        }
      })
  });
  window
    .title("Outbox")
    .inner_size(1190., 842.)
    .min_inner_size(400., 550.)
    .prevent_overflow()
    .center()
    .on_navigation(local_page)
    .on_new_window(links(tauri_plugin_opener::open_url))
    .on_web_resource_request(move |request, response| {
      resource(request.uri().path(), response, reader.is_signed_in());
    })
    .on_page_load(|window, event| {
      if matches!(event.event(), PageLoadEvent::Started) {
        window.state::<Snapshots>().close();
      }
      let _ = update_navigation(window.app_handle());
    })
    .build()
    .map(drop)
}

#[cfg(test)]
mod tests {
  use super::*;
  use tauri::test::{MockRuntime, mock_builder, mock_context, noop_assets};

  #[test]
  fn an_ordinary_launch_starts_signed_out_with_one_window() {
    let reader = App::new(None, None, vec![]).unwrap();
    let app = crate::with_reader(mock_builder(), reader.clone())
      .build(mock_context(noop_assets()))
      .unwrap();
    create(&app).unwrap();
    update_navigation(app.handle()).unwrap();
    assert!(!reader.is_signed_in());
    assert_eq!(app.webview_windows().len(), 1);
    assert!(app.get_webview_window("main").is_some());
  }

  #[tokio::test(start_paused = true)]
  async fn an_unresponsive_check_exits_with_an_error() {
    let ready = Notify::new();
    assert_eq!(check_status(&ready).await, 1);
    ready.notify_one();
    assert_eq!(check_status(&ready).await, 0);
  }

  #[test]
  fn only_web_links_leave_the_reader_and_no_popup_gets_created() {
    let opened = std::cell::RefCell::new(Vec::new());
    let handler = links::<MockRuntime, ()>(|url, program| {
      assert_eq!(program, None);
      opened.borrow_mut().push(url);
      Ok(())
    });
    for link in [
      "https://example.org/",
      "bunker://secret",
      "tauri://localhost/",
    ] {
      let response = handler(Url::parse(link).unwrap(), ());
      assert!(matches!(response, NewWindowResponse::Deny));
    }
    assert_eq!(*opened.borrow(), ["https://example.org/"]);
  }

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
