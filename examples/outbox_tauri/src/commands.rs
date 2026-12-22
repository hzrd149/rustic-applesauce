//! Only the reader operations are exposed to the embedded page.

use std::sync::Arc;

use outbox::{App, ReaderError, Settings};
use tauri::State;

use crate::snapshots::Snapshots;

// Native WebViews have platform-dependent origins. Bind the proof to the
// same reserved local audience on every desktop, without opening a socket.
const LOGIN_URL: &str = "https://tauri.localhost/api/login";

#[tauri::command]
pub fn profile(reader: State<'_, Arc<App>>, key: String) -> Result<(), ReaderError> {
  reader.profile(&key)
}

#[tauri::command]
pub async fn avatar(reader: State<'_, Arc<App>>, key: String) -> Result<String, &'static str> {
  reader.avatar(&key).await.ok_or("Portrait unavailable.")
}

#[tauri::command]
pub fn challenge(reader: State<'_, Arc<App>>) -> String {
  reader.challenge()
}

#[tauri::command]
pub fn login(reader: State<'_, Arc<App>>, authorization: String) -> Result<(), ReaderError> {
  reader.login(&authorization, LOGIN_URL)
}

#[tauri::command]
pub fn logout(reader: State<'_, Arc<App>>) {
  reader.logout();
}

#[tauri::command]
pub fn retry(reader: State<'_, Arc<App>>) -> Result<(), ReaderError> {
  reader.retry()
}

#[tauri::command]
pub fn settings(reader: State<'_, Arc<App>>, settings: Settings) -> Result<(), ReaderError> {
  reader.settings(settings)
}

#[tauri::command]
pub fn subscribe(reader: State<'_, Arc<App>>, feeds: State<'_, Snapshots>) -> u32 {
  feeds.subscribe(reader.updates())
}

#[tauri::command]
pub async fn next_snapshot(
  feeds: State<'_, Snapshots>,
  token: u32,
) -> Result<String, &'static str> {
  feeds.next(token).await
}

#[tauri::command]
pub fn unsubscribe(feeds: State<'_, Snapshots>, token: u32) {
  feeds.unsubscribe(token);
}
