use base64::{Engine as _, engine::general_purpose::STANDARD};
use outbox::{App, fixture};
use rustic_applesauce::{
  EventTemplate,
  helpers::{npub_encode, unix_now},
  signers::{PrivateKeySigner, Signer},
};
use serde_json::{Value, json};
use tauri::{
  WebviewWindowBuilder,
  ipc::{CallbackFn, InvokeBody},
  test::{INVOKE_KEY, get_ipc_response, mock_builder, mock_context, noop_assets},
  webview::InvokeRequest,
};

use super::*;

fn invoke(
  window: &tauri::WebviewWindow<tauri::test::MockRuntime>,
  name: &str,
  args: Value,
) -> Result<Value, Value> {
  let request = InvokeRequest {
    cmd: name.into(),
    callback: CallbackFn(0),
    error: CallbackFn(1),
    url: if cfg!(windows) {
      "http://tauri.localhost"
    } else {
      "tauri://localhost"
    }
    .parse()
    .unwrap(),
    body: InvokeBody::Json(args),
    headers: Default::default(),
    invoke_key: INVOKE_KEY.into(),
  };
  get_ipc_response(window, request).map(|body| body.deserialize().unwrap())
}

#[test]
fn the_window_controls_the_same_signed_network_via_ipc() {
  let network = tauri::async_runtime::block_on(fixture::start()).unwrap();
  let key = npub_encode(&network.source.pubkey).unwrap();
  let reader = App::new(Some(network), None, vec![]).unwrap();
  let driver = tauri::async_runtime::spawn(reader.clone().drive());
  let app = with_reader(mock_builder(), reader.clone())
    .build(mock_context(noop_assets()))
    .unwrap();
  let window = WebviewWindowBuilder::new(&app, "main", Default::default())
    .build()
    .unwrap();
  let call = |cmd, args| invoke(&window, cmd, args);
  assert!(call("profile", json!({"key":"nsec1"})).is_err());
  assert!(call("avatar", json!({"key":"unknown"})).is_err());
  assert!(call("avatar", json!({})).is_err());
  assert!(call("next_snapshot", json!({})).is_err());
  assert!(call("retry", json!({})).is_err());
  assert!(call("open", json!({})).is_err());
  let token = call("subscribe", json!({})).unwrap();
  let next = || {
    let json = call("next_snapshot", json!({"token":token})).unwrap();
    serde_json::from_str::<Value>(json.as_str().unwrap()).unwrap()
  };
  assert!(next().is_null());
  call("profile", json!({"key":key})).unwrap();
  let first = next();
  assert_eq!(first["access"], "read-only");
  let mut settings = first["settings"].clone();
  settings["live"] = false.into();
  call("settings", json!({"settings":settings})).unwrap();
  call("retry", json!({})).unwrap();
  assert_eq!(next()["settings"]["live"], false);
  call("logout", json!({})).unwrap();
  assert!(next().is_null());
  call("unsubscribe", json!({"token":token})).unwrap();
  assert!(call("next_snapshot", json!({"token":token})).is_err());

  let challenge = call("challenge", json!({})).unwrap();
  let signer = PrivateKeySigner::new();
  let proof = tauri::async_runtime::block_on(signer.sign_event(EventTemplate {
    kind: 27_235,
    created_at: unix_now(),
    tags: vec![
      vec!["u".into(), "https://tauri.localhost/api/login".into()],
      vec!["method".into(), "POST".into()],
      vec!["challenge".into(), challenge.as_str().unwrap().into()],
    ],
    content: String::new(),
  }))
  .unwrap();
  let auth = format!(
    "Nostr {}",
    STANDARD.encode(serde_json::to_vec(&proof).unwrap())
  );
  let args = json!({"authorization":auth});
  call("login", args.clone()).unwrap();
  let state: Value = serde_json::from_str(&reader.state()).unwrap();
  assert_eq!(state["access"], "remote");
  assert_eq!(state["pubkey"], signer.public_key());
  assert!(call("login", args).is_err());
  call("logout", json!({})).unwrap();
  assert!(!reader.is_signed_in());
  for action in ["feed", "people", "saved", "search", "settings", "other"] {
    menu::select(app.handle(), tauri::menu::MenuEvent { id: action.into() });
  }
  driver.abort();
}
