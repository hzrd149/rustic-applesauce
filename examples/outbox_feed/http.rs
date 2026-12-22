//! Serve the shared reader over loopback HTTP and server-sent events.

use std::{convert::Infallible, io, net::Ipv4Addr, sync::Arc};

use axum::{
  Json, Router,
  body::Bytes,
  extract::{DefaultBodyLimit, Path, Request, State},
  http::{HeaderMap, Method, StatusCode, Uri, header},
  middleware::{self, Next},
  response::{
    Html, IntoResponse, Sse,
    sse::{Event, KeepAlive},
  },
  routing::{get, post},
};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio_util::task::AbortOnDropHandle;

use crate::{
  model::Settings,
  reader::{App, ReaderError},
  web,
};

// The server owns both tasks. Dropping it closes open event streams too.
pub struct Server {
  pub url: String,
  _http: AbortOnDropHandle<io::Result<()>>,
  _driver: AbortOnDropHandle<()>,
}

pub async fn serve(app: Arc<App>, port: u16) -> io::Result<Server> {
  let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
  let address = socket.local_addr().expect("bound loopback listener");
  let routes = router(app.clone(), address);
  Ok(Server {
    url: format!("http://{address}"),
    _http: AbortOnDropHandle::new(tokio::spawn(axum::serve(socket, routes).into_future())),
    _driver: AbortOnDropHandle::new(tokio::spawn(app.drive())),
  })
}

fn router(app: Arc<App>, address: std::net::SocketAddr) -> Router {
  let host = address.to_string();
  let origin = format!("http://{address}");
  let local = middleware::from_fn(move |request: Request, next: Next| {
    let headers = request.headers();
    let allowed = headers
      .get(header::HOST)
      .is_some_and(|h| h == host.as_str())
      && (request.method() != Method::POST
        || headers
          .get(header::ORIGIN)
          .is_some_and(|h| h == origin.as_str()));
    async move {
      if !allowed {
        return StatusCode::FORBIDDEN.into_response();
      }
      let mut response = next.run(request).await;
      let headers = response.headers_mut();
      headers
        .entry(header::CONTENT_SECURITY_POLICY)
        .or_insert(web::POLICY.parse().unwrap());
      headers.insert("cross-origin-opener-policy", "same-origin".parse().unwrap());
      headers.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
      headers.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
      headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
      response
    }
  });
  web::assets()
    .route("/", get(home))
    .route("/api/state", get(state))
    .route("/api/avatar/{key}", get(avatar))
    .route("/api/events", get(events))
    .route("/api/settings", post(settings))
    .route("/api/profile", post(profile))
    .route("/api/challenge", post(challenge))
    .route("/api/login", post(login))
    .route("/api/logout", post(logout))
    .route("/api/retry", post(retry))
    .layer(DefaultBodyLimit::max(8192))
    .layer(local)
    .with_state(app)
}

async fn home(State(app): State<Arc<App>>) -> impl IntoResponse {
  if app.is_signed_in() {
    Html(include_str!("web/index.html")).into_response()
  } else {
    (
      [(header::CONTENT_SECURITY_POLICY, web::LOGIN_POLICY)],
      Html(include_str!("web/login.html")),
    )
      .into_response()
  }
}

async fn state(State(app): State<Arc<App>>) -> impl IntoResponse {
  ([(header::CONTENT_TYPE, "application/json")], app.state())
}

async fn avatar(
  State(app): State<Arc<App>>,
  Path(key): Path<String>,
  headers: HeaderMap,
) -> Result<String, StatusCode> {
  if headers
    .get("sec-fetch-site")
    .is_some_and(|site| site != "same-origin")
  {
    return Err(StatusCode::FORBIDDEN);
  }
  app.avatar(&key).await.ok_or(StatusCode::NOT_FOUND)
}

async fn events(State(app): State<Arc<App>>) -> impl IntoResponse {
  let updates = app
    .updates()
    .map(|view| Ok::<_, Infallible>(Event::default().data(view)));
  Sse::new(updates).keep_alive(KeepAlive::default())
}

type Update = Result<StatusCode, ReaderError>;

impl IntoResponse for ReaderError {
  fn into_response(self) -> axum::response::Response {
    match self {
      Self::Invalid(message) => (StatusCode::BAD_REQUEST, message),
      Self::Unauthorized(message) => (StatusCode::UNAUTHORIZED, message),
    }
    .into_response()
  }
}

async fn settings(State(app): State<Arc<App>>, Json(value): Json<Settings>) -> Update {
  app.settings(value)?;
  Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
  key: String,
}

async fn profile(State(app): State<Arc<App>>, Json(value): Json<Profile>) -> Update {
  app.profile(&value.key)?;
  Ok(StatusCode::NO_CONTENT)
}

async fn challenge(State(app): State<Arc<App>>) -> String {
  app.challenge()
}

async fn login(State(app): State<Arc<App>>, uri: Uri, headers: HeaderMap, body: Bytes) -> Update {
  if uri.query().is_some() || !body.is_empty() {
    return Err(ReaderError::Invalid(
      "Sign-in requires an empty POST to /api/login.",
    ));
  }
  // The middleware has matched Host to the listener's exact loopback address.
  let host = headers[header::HOST].to_str().expect("validated Host");
  let url = format!("http://{host}/api/login");
  let authorization = headers
    .get(header::AUTHORIZATION)
    .and_then(|header| header.to_str().ok())
    .unwrap_or_default();
  app.login(authorization, &url)?;
  Ok(StatusCode::NO_CONTENT)
}

async fn logout(State(app): State<Arc<App>>) -> StatusCode {
  app.logout();
  StatusCode::NO_CONTENT
}

async fn retry(State(app): State<Arc<App>>) -> Update {
  app.retry()?;
  Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests;
