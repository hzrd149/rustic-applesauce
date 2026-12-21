mod discovery;
pub mod relay_common;
pub mod relay_group;
pub mod relay_websocket;

#[cfg(test)]
fn note(id: &str) -> rustic_applesauce::Event {
  rustic_applesauce::Event {
    id: id.into(),
    pubkey: "alice".into(),
    created_at: 20,
    kind: 1,
    content: "note".into(),
    tags: vec![],
    sig: String::new(),
  }
}
