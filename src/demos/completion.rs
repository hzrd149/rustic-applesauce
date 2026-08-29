use futures_util::StreamExt;
use nostr_streams::nak_req;

pub async fn run() {
  println!("=== completion: finite REQ — nak exits on EOSE, stdout EOF becomes None ===");
  println!("[demo] adapters like .fuse() / .take() are lazy — nothing flows until next()");

  let mut stream = nak_req(
    &["-k", "1", "-l", "25"],
    &["wss://nos.lol", "wss://relay.damus.io"],
    false,
  )
  .fuse();

  let mut count = 0u64;
  while let Some(event) = stream.next().await {
    count += 1;
    println!(
      "[stream] #{count} kind={} created_at={} id={}.. content=\"{}\"",
      event.kind,
      event.created_at,
      &event.id[..8],
      event.snippet(60)
    );
  }

  println!("[stream] None received — complete after {count} events");
  let again = stream.next().await;
  println!("[stream] next() after completion: {again:?} — fuse makes None sticky");
  println!("[demo] with --stream (keep_open) nak never exits, so the stream never completes");
}
