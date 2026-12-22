//! Bounded thumbnails for untrusted profile pictures. Neither the browser nor
//! the native renderer sees the source bytes or follows a profile's redirects.

use std::{
  io::Cursor,
  net::IpAddr,
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  time::Duration,
};

use futures_util::future::BoxFuture;
use image::{GenericImageView, ImageFormat, ImageReader, Limits, imageops};
use lru::LruCache;
use reqwest::{
  Client, Response, Url,
  dns::{Addrs, Name, Resolve, Resolving},
  header::LOCATION,
  redirect::Policy,
};
use tokio::{
  sync::{OnceCell, Semaphore},
  time::{Instant, timeout},
};

const MAX_URL: usize = 2048;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const CACHE_SIZE: usize = 256;
const ACTIVE: usize = 8;
const DEADLINE: Duration = Duration::from_secs(12);

type Get<'a> = dyn FnMut(Url) -> BoxFuture<'static, Option<Response>> + Send + 'a;

#[derive(Clone)]
pub struct Avatars {
  client: Client,
  shared: Arc<Cache>,
}

struct Cache {
  entries: Mutex<LruCache<String, Arc<OnceCell<Portrait>>>>,
  pending: Semaphore,
  active: Arc<Semaphore>,
}

struct Portrait {
  png: Option<Vec<u8>>,
  expires: Instant,
}

// Decoded desktop handles and sanitized bytes follow the same retry policy.
pub(crate) fn cache_ttl(loaded: bool) -> Duration {
  Duration::from_secs(if loaded { 900 } else { 60 })
}

impl Portrait {
  fn new(png: Option<Vec<u8>>) -> Self {
    let expires = Instant::now() + cache_ttl(png.is_some());
    Self { png, expires }
  }
}

impl Default for Avatars {
  fn default() -> Self {
    let client = Client::builder()
      .https_only(true)
      .no_proxy()
      .referer(false)
      .redirect(Policy::none())
      .dns_resolver(Arc::new(PublicDns))
      .pool_max_idle_per_host(1)
      .pool_idle_timeout(Duration::from_secs(10))
      .user_agent("Outbox/0.1")
      .build()
      .expect("valid HTTPS client configuration");
    Self {
      client,
      shared: Arc::new(Cache {
        entries: Mutex::new(LruCache::new(
          NonZeroUsize::new(CACHE_SIZE).expect("positive capacity"),
        )),
        pending: Semaphore::new(64),
        active: Arc::new(Semaphore::new(ACTIVE)),
      }),
    }
  }
}

impl Avatars {
  pub async fn load(&self, url: &str) -> Option<Vec<u8>> {
    self
      .load_with(url, &mut |url| {
        let request = self.client.get(url);
        Box::pin(async move { request.send().await.ok() })
      })
      .await
  }

  async fn load_with(&self, url: &str, get: &mut Get<'_>) -> Option<Vec<u8>> {
    if url.len() > MAX_URL {
      return None;
    }
    // A canceled initializer leaves its cell available to the next reader.
    // Never hold the cache lock while waiting for a network or decoder slot.
    let (cell, _ticket) = {
      let mut entries = self.shared.entries.lock().expect("avatar cache");
      if let Some(hit) = entries.get(url).and_then(|cell| cell.get()) {
        if hit.expires > Instant::now() {
          return hit.png.clone();
        }
        entries.pop(url);
      }
      let ticket = self.shared.pending.try_acquire().ok()?;
      let cell = entries.get_or_insert_ref(url, Default::default).clone();
      (cell, ticket)
    };
    let portrait = cell
      .get_or_init(|| async {
        let job = async {
          let permit = self
            .shared
            .active
            .clone()
            .acquire_owned()
            .await
            .expect("open semaphore");
          let bytes = fetch(url, get).await?;
          // A timeout cannot stop a blocking decoder. Keep its permit until
          // the work actually finishes, even if the request has gone away.
          tokio::task::spawn_blocking(move || {
            let _permit = permit;
            thumbnail(&bytes)
          })
          .await
          .ok()
          .flatten()
        };
        Portrait::new(timeout(DEADLINE, job).await.unwrap_or_default())
      })
      .await;
    portrait.png.clone()
  }

  #[cfg(test)]
  pub fn seed(&self, url: &str, bytes: Vec<u8>) {
    let cell = OnceCell::new_with(Some(Portrait::new(Some(bytes))));
    self
      .shared
      .entries
      .lock()
      .unwrap()
      .put(url.into(), Arc::new(cell));
  }
}

fn portrait_url(raw: &str) -> Option<Url> {
  if raw.len() > MAX_URL || raw.contains(['\\', '#']) || raw.chars().any(char::is_control) {
    return None;
  }
  let authority = raw
    .strip_prefix("https://")?
    .split(['/', '?'])
    .next()
    .unwrap_or_default();
  if authority.is_empty() || authority.contains('@') {
    return None;
  }
  let url = Url::parse(raw).ok()?;
  let host = url.domain()?;
  let (_, suffix) = host.rsplit_once('.')?;
  if url.port().is_some()
    || host.split('.').any(str::is_empty)
    || matches!(
      suffix,
      "alt"
        | "arpa"
        | "example"
        | "i2p"
        | "internal"
        | "invalid"
        | "local"
        | "localhost"
        | "onion"
        | "test"
    )
  {
    return None;
  }
  Some(url)
}

// Supply checked addresses directly to the HTTP connector on every new
// connection. No second DNS lookup can substitute a private destination.
struct PublicDns;

impl Resolve for PublicDns {
  fn resolve(&self, name: Name) -> Resolving {
    Box::pin(async move {
      let addresses = tokio::net::lookup_host((name.as_str().to_owned(), 443)).await?;
      Ok(Box::new(addresses.filter(|address| public_address(address.ip()))) as Addrs)
    })
  }
}

// Match the discovery demo's exclusions for local, special-use and
// transitional addresses, including IPv4 embedded in IPv6.
fn public_address(ip: IpAddr) -> bool {
  match ip.to_canonical() {
    IpAddr::V4(ip) => !matches!(
      ip.octets(),
      [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 0, 0 | 2, _]
        | [192, 31, 196, _]
        | [192, 52, 193, _]
        | [192, 88, 99, _]
        | [192, 168, ..]
        | [192, 175, 48, _]
        | [198, 18 | 19, ..]
        | [198, 51, 100, _]
        | [203, 0, 113, _]
    ),
    IpAddr::V6(ip) => {
      matches!(ip.segments(), [0x2000..=0x3fff, ..])
        && !matches!(
          ip.segments(),
          [0x2001, 0..=0x1ff | 0xdb8, ..]
            | [0x2002, ..]
            | [0x2620, 0x4f, 0x8000, ..]
            | [0x3fff, 0..=0xfff, ..]
        )
    }
  }
}

async fn fetch(raw: &str, get: &mut Get<'_>) -> Option<Vec<u8>> {
  let mut url = portrait_url(raw)?;
  for _ in 0..=2 {
    let mut response = get(url.clone()).await?;
    if response.status().is_redirection() {
      let location = response.headers().get(LOCATION)?.to_str().ok()?;
      url = portrait_url(url.join(location).ok()?.as_str())?;
      continue;
    }
    if !response.status().is_success()
      || response
        .content_length()
        .is_some_and(|size| size > MAX_BYTES as u64)
    {
      return None;
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
      if chunk.len() > MAX_BYTES - data.len() {
        return None;
      }
      data.extend_from_slice(&chunk);
    }
    return Some(data);
  }
  None
}

fn thumbnail(data: &[u8]) -> Option<Vec<u8>> {
  let format = image::guess_format(data).ok()?;
  if !matches!(
    format,
    ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP | ImageFormat::Gif
  ) {
    return None;
  }
  let mut limits = Limits::default();
  limits.max_image_width = Some(2048);
  limits.max_image_height = Some(2048);
  limits.max_alloc = Some(32 * 1024 * 1024);
  let mut reader = ImageReader::with_format(Cursor::new(data), format);
  reader.limits(limits);
  let image = reader.decode().ok()?;
  let (w, h) = image.dimensions();
  // Crop first to avoid upscaling an extremely tall or wide source.
  let edge = w.min(h);
  let square = image.view((w - edge) / 2, (h - edge) / 2, edge, edge);
  let thumb = imageops::resize(&*square, 128, 128, imageops::FilterType::Triangle);
  let mut output = Cursor::new(Vec::new());
  thumb
    .write_to(&mut output, ImageFormat::Png)
    .ok()
    .map(|()| output.into_inner())
}

#[cfg(test)]
mod tests;
