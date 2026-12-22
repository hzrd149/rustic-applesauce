//! Exercise the local feed through the same SSE endpoint as a browser.

use futures_util::{Stream, StreamExt, TryStreamExt};
use rustic_applesauce::helpers::npub_encode;
use serde_json::Value;
use tokio::io::AsyncBufReadExt;
use tokio_stream::wrappers::LinesStream;
use tokio_util::io::StreamReader;

use crate::{reader::App, sample};

// Every frame in our stream carries a single line of JSON. Read across HTTP
// chunks, including a chunk boundary in the middle of a UTF-8 character.
pub fn views(response: reqwest::Response) -> impl Stream<Item = Value> + Unpin {
  let chunks = response.bytes_stream().map_err(std::io::Error::other);
  let lines = StreamReader::new(chunks).lines();
  LinesStream::new(lines).filter_map(|line| {
    let line = line.expect("sample event stream");
    let view = line
      .strip_prefix("data:")
      .map(|data| serde_json::from_str(data).expect("sample feed snapshot"));
    std::future::ready(view)
  })
}

pub async fn until(
  stream: &mut (impl Stream<Item = Value> + Unpin),
  ready: impl Fn(&Value) -> bool,
) -> Value {
  loop {
    let view = stream.next().await.expect("sample feed is still running");
    if ready(&view) {
      return view;
    }
  }
}

pub async fn run(url: &str, app: &App) {
  let client = reqwest::Client::builder()
    .no_proxy()
    .build()
    .expect("local HTTP client");
  let fixture = app.fixture.as_ref().expect("offline relay network");
  let key = npub_encode(&fixture.source.pubkey).expect("fixture public key");
  client
    .post(format!("{url}/api/profile"))
    .header("Origin", url)
    .json(&serde_json::json!({ "key": key }))
    .send()
    .await
    .and_then(reqwest::Response::error_for_status)
    .expect("open the offline feed read-only");
  let response = client
    .get(format!("{url}/api/events"))
    .send()
    .await
    .and_then(reqwest::Response::error_for_status)
    .expect("sample SSE connection");
  let mut stream = views(response);
  until(&mut stream, |state| {
    let feed = &state["feed"];
    feed["notes"][0]["content"] == sample::POSTS[0].2
      && feed["relays"].as_array().is_some_and(|routes| {
        !routes.is_empty()
          && routes
            .iter()
            .all(|route| route["requests"].as_u64().unwrap_or_default() > 0)
      })
  })
  .await;
  fixture.post().await;
  until(&mut stream, |state| {
    let newest = &state["feed"]["notes"][0];
    newest["content"] == sample::LIVE[0].1 && newest["relays"][0].is_string()
  })
  .await;
  println!("Verified outbox history, live delivery and relay provenance.");
}
