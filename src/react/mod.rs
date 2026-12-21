pub mod helpers;
pub mod hooks;
pub mod providers;
mod state;

pub use providers::*;

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use crate::{
    accounts::AccountManager,
    actions::ActionRunner,
    content::text::get_parsed_content,
    react::{self, helpers, hooks, providers},
    signers::PrivateKeySigner,
    store::EventStore,
  };

  #[test]
  fn public_react_facade_exposes_the_same_services_to_provider_hook_and_render_namespaces() {
    let accounts = Arc::new(AccountManager::new());
    let store = Arc::new(EventStore::new());
    let runner = Arc::new(ActionRunner::new(
      (*store).clone(),
      Arc::new(PrivateKeySigner::new()),
    ));
    let tree = react::accounts_provider(&react::Providers::default(), Some(accounts.clone()));
    let tree = react::event_store_provider(&tree, store.clone());
    let tree = react::actions_provider(&tree, Some(runner.clone()));
    assert!(Arc::ptr_eq(
      react::ACCOUNTS_CONTEXT.get(&tree).unwrap(),
      &accounts
    ));
    assert!(Arc::ptr_eq(
      providers::ACTIONS_CONTEXT.get(&tree).unwrap(),
      &runner
    ));
    assert!(Arc::ptr_eq(
      react::EVENT_STORE_CONTEXT.get(&tree).unwrap(),
      &store
    ));
    assert!(Arc::ptr_eq(
      hooks::use_account_manager(&tree).unwrap(),
      &accounts
    ));
    assert!(Arc::ptr_eq(
      hooks::use_action_runner(&tree).unwrap(),
      &runner
    ));
    assert!(Arc::ptr_eq(hooks::use_event_store(&tree).unwrap(), &store));

    let root = get_parsed_content("https://example.com");
    let handlers: Vec<helpers::LinkRenderer<String>> = vec![];
    let map = hooks::ComponentMap::default().with("link", helpers::build_link_renderer(handlers));
    let direct = helpers::render_nast(&root, &map);
    let view = hooks::use_render_nast(&mut hooks::RenderMemo::default(), Some(root), &map).unwrap();
    assert_eq!(view.as_ref(), direct.as_slice());
    assert_eq!(view[0].value, "https://example.com");
  }
}
