use axum::{Router, http::header, routing::get};

pub const POLICY: &str = "default-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'none'";
// Only the sign-in page can talk to a user-selected NIP-46 signer relay.
pub const LOGIN_POLICY: &str = "default-src 'self'; img-src 'self' data:; connect-src 'self' wss:; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'none'";

// All assets ship with the example. No bundler, CDNs or network image requests.
pub fn assets<S: Clone + Send + Sync + 'static>() -> Router<S> {
  let mut router = Router::new();
  for (path, mime, body) in [
    (
      "/reader.js",
      "text/javascript",
      include_bytes!("web/reader.js").as_slice(),
    ),
    (
      "/login.js",
      "text/javascript",
      include_bytes!("web/login.js").as_slice(),
    ),
    (
      "/login.css",
      "text/css",
      include_bytes!("web/login.css").as_slice(),
    ),
    (
      "/sigport.mjs",
      "text/javascript",
      include_bytes!("web/sigport.mjs").as_slice(),
    ),
    (
      "/styles.css",
      "text/css",
      include_bytes!("web/styles.css").as_slice(),
    ),
    (
      "/app.js",
      "text/javascript",
      include_bytes!("web/app.js").as_slice(),
    ),
    (
      "/view.js",
      "text/javascript",
      include_bytes!("web/view.js").as_slice(),
    ),
    (
      "/panels.js",
      "text/javascript",
      include_bytes!("web/panels.js").as_slice(),
    ),
    (
      "/icons.js",
      "text/javascript",
      include_bytes!("web/icons.js").as_slice(),
    ),
    (
      "/images/people.webp",
      "image/webp",
      include_bytes!("web/images/people.webp").as_slice(),
    ),
    (
      "/images/studio.webp",
      "image/webp",
      include_bytes!("web/images/studio.webp").as_slice(),
    ),
    (
      "/images/lake.webp",
      "image/webp",
      include_bytes!("web/images/lake.webp").as_slice(),
    ),
  ] {
    router = router.route(
      path,
      get(move || async move { ([(header::CONTENT_TYPE, mime)], body) }),
    );
  }
  router
}
