//! Native shortcuts use the same actions as the visible feed controls.

use tauri::{
  AppHandle, Manager, Runtime,
  menu::{Menu, MenuEvent, MenuItem, Submenu},
};

const ITEMS: [(&str, &str, &str, &str); 5] = [
  ("feed", "Following", "1", "nav [data-page=feed]"),
  ("people", "People", "2", "nav [data-page=people]"),
  ("saved", "Saved", "3", "nav [data-page=saved]"),
  ("search", "Search…", "F", "#searchButton"),
  (
    "settings",
    "Relay Settings…",
    "Comma",
    "[data-action=settings]",
  ),
];

fn navigation<R: Runtime>(app: &AppHandle<R>) -> tauri::Result<Submenu<R>> {
  Submenu::with_id(app, "go", "Go", false).and_then(|go| {
    ITEMS
      .into_iter()
      .try_for_each(|(id, name, key, _)| {
        let shortcut = format!("CmdOrCtrl+{key}");
        MenuItem::with_id(app, id, name, true, Some(shortcut)).and_then(|item| go.append(&item))
      })
      .map(|()| go)
  })
}

pub fn build<R: Runtime>(app: &AppHandle<R>) -> tauri::Result<Menu<R>> {
  Menu::default(app).and_then(|menu| {
    navigation(app)
      .and_then(|go| menu.insert(&go, 2))
      .map(|()| menu)
  })
}

pub fn select<R: Runtime>(app: &AppHandle<R>, event: MenuEvent) {
  if let Some(window) = app.get_webview_window("main")
    && let Some((_, _, _, target)) = ITEMS.iter().find(|item| item.0 == event.id().as_ref())
  {
    // All selectors are compile-time constants. Nothing from a note enters JS.
    let _ = window.eval(format!(
      "document.querySelector('dialog[open]')?.close();document.querySelector('{target}')?.click()"
    ));
  }
}
