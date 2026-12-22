//! One local reader, shared by every browser tab.

use std::{convert::Infallible, io, net::Ipv4Addr, sync::Arc, time::Duration};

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
use serde::{Deserialize, Serialize};
use tokio::{
  net::TcpListener,
  sync::{Notify, watch},
};
use tokio_util::task::AbortOnDropHandle;

use crate::{
  auth::Challenges,
  avatars::Avatars,
  feed,
  fixture::Fixture,
  model::{Settings, Snapshot, Source, public_relays, read_only_key},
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

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Access {
  ReadOnly,
  Remote,
}

struct Reader {
  source: Source,
  access: Access,
  avatars: Avatars,
  settings: watch::Sender<Settings>,
  snapshots: watch::Sender<Snapshot>,
}

// Serialize straight from the watch borrows, without cloning every profile,
// note and relay allocation for each open tab.
#[derive(Serialize)]
struct View<'a> {
  demo: bool,
  access: Access,
  pubkey: &'a str,
  allowed: &'a [String],
  settings: &'a Settings,
  feed: &'a Snapshot,
}

impl Reader {
  fn new(source: Source, access: Access) -> Arc<Self> {
    Arc::new(Self {
      access,
      avatars: Avatars::default(),
      settings: watch::Sender::new(Settings::new(&source)),
      snapshots: watch::Sender::new(Snapshot {
        loading: true,
        ..Default::default()
      }),
      source,
    })
  }

  fn view(&self, demo: bool) -> String {
    serde_json::to_string(&View {
      demo,
      access: self.access,
      pubkey: &self.source.pubkey,
      allowed: &self.source.allowed,
      settings: &self.settings.borrow(),
      feed: &self.snapshots.borrow(),
    })
    .expect("reader state contains only JSON-compatible fields")
  }
}

pub struct App {
  pub fixture: Option<Fixture>,
  public_relays: Vec<String>,
  current: watch::Sender<Option<Arc<Reader>>>,
  challenges: Challenges,
  opened: Notify,
}

impl App {
  pub fn new(
    fixture: Option<Fixture>,
    key: Option<&str>,
    extra: Vec<String>,
  ) -> Result<Arc<Self>, &'static str> {
    let app = Arc::new(Self {
      fixture,
      public_relays: public_relays(extra)?,
      current: watch::Sender::new(None),
      challenges: Challenges::default(),
      opened: Notify::new(),
    });
    if let Some(key) = key {
      let reader = app.reader(read_only_key(key)?, Access::ReadOnly);
      app.current.send_replace(Some(reader));
    }
    Ok(app)
  }

  fn reader(&self, pubkey: String, access: Access) -> Arc<Reader> {
    let source = match &self.fixture {
      Some(fixture) => Source {
        pubkey,
        ..fixture.source.clone()
      },
      None => Source::public(pubkey, &self.public_relays),
    };
    Reader::new(source, access)
  }

  // Only metadata in this reader can name an image host. A client supplies
  // a profile key, never a URL. Release both watch borrows before network I/O.
  pub async fn avatar(&self, key: &str) -> Option<String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let current = self.current.subscribe();
    let reader = current.borrow().clone()?;
    let url = {
      let snapshot = reader.snapshots.borrow();
      std::iter::once(&snapshot.owner)
        .chain(&snapshot.people)
        .find(|person| person.pubkey == key)?
        .picture
        .clone()?
    };
    let png = reader.avatars.load(&url).await?;
    // Discard a delayed result if the reader signed out or switched profiles.
    (!current.has_changed().unwrap_or(true))
      .then(|| format!("data:image/png;base64,{}", STANDARD.encode(png)))
  }

  // Serialize the proof check and session swap with logout. A late signature
  // cannot reopen a reader after another tab has ended the session.
  fn sign_in(&self, access: Access, identify: impl FnOnce() -> Option<String>) -> Update {
    let changed = self.current.send_if_modified(|current| {
      let Some(pubkey) = identify() else {
        return false;
      };
      self.challenges.clear();
      *current = Some(self.reader(pubkey, access));
      true
    });
    if changed {
      Ok(StatusCode::NO_CONTENT)
    } else {
      Err((
        StatusCode::UNAUTHORIZED,
        "Invalid or expired sign-in proof.",
      ))
    }
  }

  // Only an open event stream creates relay demand. Closing the last tab
  // closes the watch channel observed by feed::run, which releases the pool.
  async fn drive(self: Arc<Self>) {
    let mut current = self.current.subscribe();
    loop {
      self.opened.notified().await;
      let Some(reader) = current
        .borrow_and_update()
        .clone()
        .filter(|r| r.snapshots.receiver_count() > 0)
      else {
        continue;
      };
      let run = feed::run(
        reader.source.clone(),
        reader.settings.subscribe(),
        reader.snapshots.clone(),
      );
      let mut tick = tokio::time::interval(Duration::from_secs(90));
      tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
      tick.tick().await;
      tokio::pin!(run);
      loop {
        tokio::select! {
          _ = current.changed() => break,
          result = &mut run => {
            if let Err(error) = result {
              reader.snapshots.send_modify(|s| {
                s.loading = false;
                s.error = Some(error.to_string());
              });
            }
            break;
          }
          // The sample network keeps publishing while live reads are paused.
          _ = tick.tick(), if self.fixture.is_some() => {
            self.fixture.as_ref().expect("offline relay network").post().await;
          }
        }
      }
    }
  }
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
  if app.current.borrow().is_some() {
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
  (
    [(header::CONTENT_TYPE, "application/json")],
    app.current.borrow().as_ref().map_or_else(
      || "null".to_owned(),
      |reader| reader.view(app.fixture.is_some()),
    ),
  )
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

// Send complete snapshots. A slow or reconnected browser only needs the
// latest one, so it never enqueues every intermediate event from a busy relay.
async fn events(State(app): State<Arc<App>>) -> impl IntoResponse {
  let updates = async_stream::stream! {
    let mut current = app.current.subscribe();
    loop {
      let active = current.borrow_and_update().clone();
      let Some(reader) = active else {
        yield Ok::<_, Infallible>(Event::default().data("null"));
        let _ = current.changed().await;
        continue;
      };
      let mut snapshots = reader.snapshots.subscribe();
      let mut settings = reader.settings.subscribe();
      app.opened.notify_one();
      loop {
        yield Ok::<_, Infallible>(Event::default().data(reader.view(app.fixture.is_some())));
        tokio::select! {
          _ = current.changed() => break,
          _ = snapshots.changed() => {},
          _ = settings.changed() => {},
        }
        // Coalesce bursts during backfill without delaying the first frame.
        tokio::time::sleep(Duration::from_millis(100)).await;
        snapshots.mark_unchanged();
        settings.mark_unchanged();
      }
    }
  };
  Sse::new(updates).keep_alive(KeepAlive::default())
}

type Update = Result<StatusCode, (StatusCode, &'static str)>;

const SIGNED_OUT: (StatusCode, &str) = (StatusCode::UNAUTHORIZED, "Sign in first.");

async fn settings(State(app): State<Arc<App>>, Json(value): Json<Settings>) -> Update {
  let current = app.current.borrow();
  let reader = current.as_ref().ok_or(SIGNED_OUT)?;
  value.validate(&reader.source).map_err(invalid)?;
  reader.settings.send_replace(value);
  Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
  key: String,
}

async fn profile(State(app): State<Arc<App>>, Json(value): Json<Profile>) -> Update {
  let pubkey = read_only_key(&value.key).map_err(invalid)?;
  app.sign_in(Access::ReadOnly, || Some(pubkey))
}

async fn challenge(State(app): State<Arc<App>>) -> String {
  app.challenges.issue()
}

async fn login(State(app): State<Arc<App>>, uri: Uri, headers: HeaderMap, body: Bytes) -> Update {
  if uri.query().is_some() || !body.is_empty() {
    return Err(invalid("Sign-in requires an empty POST to /api/login."));
  }
  // The middleware has matched Host to the listener's exact loopback address.
  let host = headers[header::HOST].to_str().expect("validated Host");
  let url = format!("http://{host}/api/login");
  app.sign_in(Access::Remote, || {
    let header = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    app.challenges.verify(header, &url)
  })
}

async fn logout(State(app): State<Arc<App>>) -> StatusCode {
  app.current.send_modify(|current| {
    app.challenges.clear();
    *current = None;
  });
  StatusCode::NO_CONTENT
}

async fn retry(State(app): State<Arc<App>>) -> Update {
  let restarted = app.current.send_if_modified(|current| {
    let Some(reader) = current else { return false };
    let next = Reader::new(reader.source.clone(), reader.access);
    next.settings.send_replace(reader.settings.borrow().clone());
    *reader = next;
    true
  });
  restarted
    .then_some(StatusCode::NO_CONTENT)
    .ok_or(SIGNED_OUT)
}

fn invalid(message: &'static str) -> (StatusCode, &'static str) {
  (StatusCode::BAD_REQUEST, message)
}

#[cfg(test)]
mod tests;
