//! One local reader, shared by every browser tab.

use std::{convert::Infallible, io, net::Ipv4Addr, sync::Arc, time::Duration};

use axum::{
  Json, Router,
  extract::{DefaultBodyLimit, Request, State},
  http::{Method, StatusCode, header},
  middleware::{self, Next},
  response::{
    IntoResponse, Sse,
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
  feed,
  fixture::Fixture,
  model::{Settings, Snapshot, Source, public_relays},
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

struct Reader {
  source: Source,
  demo: bool,
  settings: watch::Sender<Settings>,
  snapshots: watch::Sender<Snapshot>,
}

// Serialize straight from the watch borrows, without cloning every profile,
// note and relay allocation for each open tab.
#[derive(Serialize)]
struct View<'a> {
  demo: bool,
  pubkey: &'a str,
  allowed: &'a [String],
  settings: &'a Settings,
  feed: &'a Snapshot,
}

impl Reader {
  fn new(source: Source, demo: bool) -> Arc<Self> {
    Arc::new(Self {
      demo,
      settings: watch::Sender::new(Settings::new(&source)),
      snapshots: watch::Sender::new(Snapshot {
        loading: true,
        ..Default::default()
      }),
      source,
    })
  }

  fn view(&self) -> String {
    serde_json::to_string(&View {
      demo: self.demo,
      pubkey: &self.source.pubkey,
      allowed: &self.source.allowed,
      settings: &self.settings.borrow(),
      feed: &self.snapshots.borrow(),
    })
    .expect("reader state contains only JSON-compatible fields")
  }
}

pub struct App {
  pub fixture: Fixture,
  public_relays: Vec<String>,
  current: watch::Sender<Arc<Reader>>,
  opened: Notify,
}

impl App {
  pub fn new(
    fixture: Fixture,
    key: Option<&str>,
    extra: Vec<String>,
  ) -> Result<Arc<Self>, &'static str> {
    let public_relays = public_relays(extra)?;
    let source = match key {
      Some(key) => Source::public(key, &public_relays)?,
      None => fixture.source.clone(),
    };
    Ok(Arc::new(Self {
      fixture,
      public_relays,
      current: watch::Sender::new(Reader::new(source, key.is_none())),
      opened: Notify::new(),
    }))
  }

  // Only an open event stream creates relay demand. Closing the last tab
  // closes the watch channel observed by feed::run, which releases the pool.
  async fn drive(self: Arc<Self>) {
    let mut current = self.current.subscribe();
    loop {
      self.opened.notified().await;
      let reader = current.borrow_and_update().clone();
      if reader.snapshots.receiver_count() == 0 {
        continue;
      }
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
          _ = tick.tick(), if reader.demo => {
            self.fixture.post().await;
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
      headers.insert(
        header::CONTENT_SECURITY_POLICY,
        web::POLICY.parse().unwrap(),
      );
      headers.insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
      headers.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
      headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
      response
    }
  });
  web::assets()
    .route("/api/state", get(state))
    .route("/api/events", get(events))
    .route("/api/settings", post(settings))
    .route("/api/profile", post(profile))
    .layer(DefaultBodyLimit::max(8192))
    .layer(local)
    .with_state(app)
}

async fn state(State(app): State<Arc<App>>) -> impl IntoResponse {
  (
    [(header::CONTENT_TYPE, "application/json")],
    app.current.borrow().view(),
  )
}

// Send complete snapshots. A slow or reconnected browser only needs the
// latest one, so it never enqueues every intermediate event from a busy relay.
async fn events(State(app): State<Arc<App>>) -> impl IntoResponse {
  let updates = async_stream::stream! {
    let mut current = app.current.subscribe();
    loop {
      let reader = current.borrow_and_update().clone();
      let mut snapshots = reader.snapshots.subscribe();
      let mut settings = reader.settings.subscribe();
      app.opened.notify_one();
      loop {
        yield Ok::<_, Infallible>(Event::default().data(reader.view()));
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

async fn settings(State(app): State<Arc<App>>, Json(value): Json<Settings>) -> Update {
  let reader = app.current.borrow();
  value.validate(&reader.source).map_err(invalid)?;
  reader.settings.send_replace(value);
  Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
  key: Option<String>,
}

async fn profile(State(app): State<Arc<App>>, Json(value): Json<Profile>) -> Update {
  let reader = match value.key {
    Some(key) => Reader::new(
      Source::public(&key, &app.public_relays).map_err(invalid)?,
      false,
    ),
    None => Reader::new(app.fixture.source.clone(), true),
  };
  app.current.send_replace(reader);
  Ok(StatusCode::NO_CONTENT)
}

fn invalid(message: &'static str) -> (StatusCode, &'static str) {
  (StatusCode::BAD_REQUEST, message)
}

#[cfg(test)]
mod tests;
