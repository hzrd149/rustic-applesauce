//! Run with cargo run --example outbox_feed. See feed.rs for the outbox pipeline.

mod check;
mod feed;
mod fixture;
mod http;
mod model;
mod sample;
mod web;

#[cfg(test)]
mod tests;

use std::{env, io, time::Duration};

type Error = Box<dyn std::error::Error + Send + Sync>;

const USAGE: &str =
  "cargo run --example outbox_feed -- [--pubkey NPUB] [--relay WSS_URL] [--port PORT] [--check]";

#[tokio::main]
async fn main() -> Result<(), Error> {
  run(env::args().skip(1), tokio::signal::ctrl_c()).await
}

async fn run(
  mut args: impl Iterator<Item = String>,
  stop: impl Future<Output = io::Result<()>>,
) -> Result<(), Error> {
  let (mut port, mut key, mut check) = (3100, None, false);
  let mut extra = vec![];
  while let Some(arg) = args.next() {
    match arg.as_str() {
      "--port" => port = args.next().ok_or(USAGE)?.parse::<u16>()?,
      "--pubkey" => key = Some(args.next().ok_or(USAGE)?),
      "--relay" => extra.push(args.next().ok_or(USAGE)?),
      "--check" => check = true,
      "--help" | "-h" => {
        println!("{USAGE}");
        return Ok(());
      }
      _ => return Err(USAGE.into()),
    }
  }

  if check && key.is_some() {
    return Err("--check uses the bundled offline feed".into());
  }
  let app = fixture::start()
    .await
    .map_err(Error::from)
    .and_then(|network| http::App::new(network, key.as_deref(), extra).map_err(Error::from))?;
  let server = http::serve(app.clone(), if check { 0 } else { port }).await?;
  println!("Outbox is listening at {}", server.url);
  if check {
    tokio::time::timeout(Duration::from_secs(15), check::run(&server.url, &app))
      .await
      .map_err(Into::into)
  } else {
    stop.await.map_err(Into::into)
  }
}

#[cfg(test)]
mod cli {
  use super::*;

  async fn command(args: &[&str]) -> Result<(), Error> {
    run(
      args.iter().map(|s| s.to_string()),
      std::future::ready(Ok(())),
    )
    .await
  }

  #[tokio::test]
  async fn the_local_check_reads_real_history_and_a_live_note() {
    command(&["--check"]).await.unwrap();
  }

  #[tokio::test]
  async fn startup_rejects_bad_options_and_unavailable_ports() {
    for args in [
      &["--port"][..],
      &["--port", "x"],
      &["--pubkey"],
      &["--relay"],
      &["--unknown"],
      &["--check", "--pubkey", "public"],
      &["--relay", "ws://untrusted"],
    ] {
      assert!(command(args).await.is_err());
    }
    let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = busy.local_addr().unwrap().port().to_string();
    assert!(command(&["--port", &port]).await.is_err());
    command(&["--port", "0"]).await.unwrap();
    command(&["--help"]).await.unwrap();
  }
}
