use super::*;
use ::http::Response as Http;
use futures_util::{FutureExt, future::ready};
use image::{Rgb, RgbImage};

const URL: &str = "https://avatars.example.org/portrait.png";

fn fixture(format: ImageFormat) -> Vec<u8> {
  let picture = RgbImage::from_fn(24, 8, |x, _| {
    if (8..16).contains(&x) {
      Rgb([50, 180, 90])
    } else {
      Rgb([255, 40, 0])
    }
  });
  let mut output = Cursor::new(vec![]);
  picture.write_to(&mut output, format).unwrap();
  output.into_inner()
}

#[test]
fn raster_portraits_are_center_cropped_and_reencoded_without_metadata() {
  for format in [
    ImageFormat::Png,
    ImageFormat::Jpeg,
    ImageFormat::WebP,
    ImageFormat::Gif,
  ] {
    let source = fixture(format);
    let png = thumbnail(&source).unwrap();
    assert_eq!(image::guess_format(&png).unwrap(), ImageFormat::Png);
    let decoded = image::load_from_memory(&png).unwrap();
    assert_eq!(decoded.dimensions(), (128, 128));
    for x in [0, 64, 127] {
      assert!(decoded.get_pixel(x, 32).0[1] > 155);
    }
    assert!(png.len() <= 96 * 1024);
  }
}

#[test]
fn only_normal_public_https_origins_are_accepted() {
  for url in [
    "not a URL",
    "https://invalid%00name.org/",
    "http://cdn.example.org/p.png",
    "https://127.1/p.png",
    "https://[::1]/p",
    "https://localhost/",
    "https://service.localhost/",
    "https://app.internal/",
    "https://meta.local/",
    "https://cache.home.arpa/",
    "https://localhost./",
    "https://test/",
    "https://name:secret@cdn.example.org/p",
    "https://@cdn.example.org/p",
    "https://cdn.example.org:8080/a",
    "https://cdn.example.org/p#fragment",
    "https://cdn.example.org/.\n",
    "https://cdn..example.org/a",
  ] {
    assert!(portrait_url(url).is_none(), "{url}");
  }
  let signed = "https://cdn.example.org/image?size=128&sig=abc%2F123";
  assert_eq!(portrait_url(signed).unwrap().as_str(), signed);
}

#[tokio::test]
async fn each_redirect_gets_the_same_validation() {
  let mut visited = vec![];
  let bytes = fetch(URL, &mut |url| {
    visited.push(url);
    ready(Some(
      match visited.len() {
        1 => Http::builder()
          .status(302)
          .header("location", "/photo")
          .body(vec![])
          .unwrap(),
        _ => Http::new(vec![1, 2, 3]),
      }
      .into(),
    ))
    .boxed()
  })
  .await;
  assert_eq!(bytes, Some(vec![1, 2, 3]));
  assert_eq!(visited[1].as_str(), "https://avatars.example.org/photo");
}

#[test]
fn unsupported_corrupt_and_excessive_sources_leave_the_initials_visible() {
  let mut oversized = Cursor::new(vec![]);
  RgbImage::new(1, 2049)
    .write_to(&mut oversized, ImageFormat::Png)
    .unwrap();
  for raw in [
    "<svg/>".as_bytes(),
    b"BMnot-an-avatar",
    b"\x89PNG\r\n\x1a\n",
    oversized.get_ref(),
  ] {
    assert!(thumbnail(raw).is_none());
  }
}

#[tokio::test]
async fn the_resolver_supplies_only_public_socket_addresses() {
  for ip in [
    "127.0.0.1",
    "10.0.0.1",
    "100.72.10.1",
    "169.254.169.254",
    "172.20.1.1",
    "192.168.9.9",
    "192.0.2.1",
    "198.18.1.1",
    "203.0.113.1",
    "224.1.1.1",
    "::1",
    "::ffff:127.0.0.1",
    "fc00::1",
    "fe80::1",
    "64:ff9b::a00:1",
    "2001:db8::1",
    "2002:7f00:1::1",
    "3fff::1",
  ] {
    assert!(!public_address(ip.parse().unwrap()), "{ip}");
  }
  assert!(public_address("2606:4700:4700::1111".parse().unwrap()));
  // Numeric input exercises lookup_host without any DNS or network traffic.
  let resolve = |host: &str| PublicDns.resolve(host.parse().unwrap());
  assert_eq!(resolve("127.0.0.1").await.unwrap().count(), 0);
  assert_eq!(
    resolve("8.8.8.8").await.unwrap().next().unwrap().port(),
    443
  );
  assert!(resolve("bad\0host").await.is_err());
}

async fn read(response: impl Into<Response>) -> Option<Vec<u8>> {
  let mut next = Some(response.into());
  fetch(URL, &mut |_| ready(next.take()).boxed()).await
}

#[tokio::test]
async fn redirects_are_finite_and_cannot_reach_a_different_trust_boundary() {
  for location in [
    "http://cdn.example.org/path",
    "https://127.0.0.1",
    "//internal.local/secret",
    "https://[",
  ] {
    let redirect = Http::builder()
      .status(302)
      .header(LOCATION, location)
      .body(vec![42])
      .unwrap();
    assert_eq!(read(redirect).await, None);
  }
  for response in [
    Http::builder().status(404),
    Http::builder().status(302),
    Http::builder().status(301).header(LOCATION, &[0x90][..]),
  ] {
    assert_eq!(read(response.body(vec![42]).unwrap()).await, None);
  }
  let mut attempts = 0;
  let looped = fetch(URL, &mut |_| {
    attempts += 1;
    ready(Some(
      Http::builder()
        .status(307)
        .header(LOCATION, "/same")
        .body(vec![])
        .unwrap()
        .into(),
    ))
    .boxed()
  })
  .await;
  assert!(looped.is_none());
  assert_eq!(attempts, 3);
}

#[tokio::test]
async fn length_and_chunked_downloads_obey_the_same_byte_limit() {
  use futures_util::stream;
  use std::io::{Error, Result};
  let large = vec![0_u8; MAX_BYTES + 1];
  assert_eq!(read(Http::new(large)).await, None);
  for end in [Ok(vec![1]), Err(Error::other("disconnected"))] {
    let stream = stream::iter([Result::Ok(vec![0; MAX_BYTES]), end]);
    assert_eq!(
      read(Http::new(reqwest::Body::wrap_stream(stream))).await,
      None
    );
  }
}

#[tokio::test]
async fn a_request_is_shared_and_canceling_a_reader_releases_capacity() {
  use std::sync::atomic::{AtomicUsize, Ordering};
  let avatars = Avatars::default();
  let mut stall = |_| std::future::pending().boxed();
  let mut pending = Box::pin(avatars.load_with(URL, &mut stall));
  assert!(futures_util::poll!(&mut pending).is_pending());
  assert_eq!(avatars.shared.active.available_permits(), ACTIVE - 1);
  drop(pending);
  assert_eq!(avatars.shared.active.available_permits(), ACTIVE);
  let downloads = AtomicUsize::new(0);
  let get = |_| {
    downloads.fetch_add(1, Ordering::Relaxed);
    async {
      tokio::task::yield_now().await;
      Some(Http::new(fixture(ImageFormat::WebP)).into())
    }
    .boxed()
  };
  let (mut first, mut second) = (get, get);
  let (one, two) = tokio::join!(
    avatars.load_with(URL, &mut first),
    avatars.load_with(URL, &mut second)
  );
  assert!(one.is_some());
  assert_eq!(one, two);
  assert_eq!(downloads.load(Ordering::Relaxed), 1);
  assert_eq!(avatars.clone().load(URL).await, one);
}

#[tokio::test(start_paused = true)]
async fn failures_expire_and_cache_size_is_bounded() {
  let avatars = Avatars::default();
  let mut attempts = 0;
  let mut failure = |_| {
    attempts += 1;
    ready(None).boxed()
  };
  assert!(avatars.load_with(URL, &mut failure).await.is_none());
  assert!(avatars.load(URL).await.is_none());
  assert_eq!(attempts, 1);
  tokio::time::advance(Duration::from_secs(61)).await;
  let start = Instant::now();
  assert!(
    avatars
      .load_with(URL, &mut |_| std::future::pending().boxed())
      .await
      .is_none()
  );
  assert_eq!(Instant::now() - start, DEADLINE);
  avatars.seed(URL, vec![1]);
  assert_eq!(avatars.load(URL).await, Some(vec![1]));
  for i in 0..CACHE_SIZE {
    avatars.seed(&format!("{URL}?id={i}"), vec![1]);
  }
  let entries = avatars.shared.entries.lock().unwrap();
  assert_eq!(entries.len(), CACHE_SIZE);
  assert!(!entries.contains(URL));
}

#[tokio::test]
async fn overlong_overloaded_or_unreachable_requests_do_not_escape_to_the_network() {
  let client = Client::builder()
    .no_proxy()
    .resolve_to_addrs("avatars.example.org", &[])
    .build()
    .unwrap();
  let avatars = Avatars {
    client,
    ..Default::default()
  };
  assert!(avatars.load(URL).await.is_none());
  assert!(avatars.load("http://127.0.0.1/").await.is_none());
  assert!(avatars.load(&"x".repeat(MAX_URL + 1)).await.is_none());
  let pending = &avatars.shared.pending;
  let _occupied = pending
    .try_acquire_many(pending.available_permits() as u32)
    .unwrap();
  assert!(
    avatars
      .load("https://avatars.example.org/b")
      .await
      .is_none()
  );
}
