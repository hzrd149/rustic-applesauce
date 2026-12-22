//! Run with cargo run --locked --manifest-path examples/outbox_tauri/Cargo.toml.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod menu;
mod snapshots;
mod window;

#[cfg(test)]
mod tests;

use std::{env, ffi::OsStr, process::ExitCode, sync::Arc};

use outbox::App;
use snapshots::Snapshots;
use tauri::{Builder, Runtime};

fn with_reader<R: Runtime>(builder: Builder<R>, reader: Arc<App>) -> Builder<R> {
  builder
    .manage(reader)
    .manage(Snapshots::default())
    .invoke_handler(tauri::generate_handler![
      commands::profile,
      commands::avatar,
      commands::challenge,
      commands::login,
      commands::logout,
      commands::retry,
      commands::settings,
      commands::subscribe,
      commands::next_snapshot,
      commands::unsubscribe,
    ])
}

fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
  let check = env::args_os().nth(1).as_deref() == Some(OsStr::new("--check"));
  let fixture = check
    .then(|| tauri::async_runtime::block_on(outbox::fixture::start()))
    .transpose()?;
  let reader = App::new(fixture, None, vec![]).expect("valid default outbox relays");
  let driver = tauri::async_runtime::spawn(reader.clone().drive());
  let app = with_reader(Builder::default(), reader)
    .plugin(tauri_plugin_clipboard_manager::init())
    .menu(menu::build)
    .on_menu_event(menu::select)
    .setup(|app| Ok(window::create(app)?))
    .build(tauri::generate_context!())?;
  let code = app.run_return(|_, _| {});
  driver.abort();
  Ok(ExitCode::from(code as u8))
}
