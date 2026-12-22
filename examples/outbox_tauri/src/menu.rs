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

pub fn build<R: Runtime>(app: &AppHandle<R>) -> tauri::Result<Menu<R>> {
  let menu = Menu::default(app)?;
  let go = Submenu::with_id(app, "go", "Go", false)?;
  for (id, name, key, _) in ITEMS {
    let shortcut = format!("CmdOrCtrl+{key}");
    go.append(&MenuItem::with_id(app, id, name, true, Some(shortcut))?)?;
  }
  menu.insert(&go, 2)?;
  Ok(menu)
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
