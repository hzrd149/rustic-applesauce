//! Cold relay-group operation builders.

#[cfg(test)]
mod tests {
  use std::collections::BTreeSet;

  /// Controllable stand-in for the fixed group admission boundary. Production
  /// code will replace its deliberately empty observation with pooled children.
  struct FixedGroupFixture {
    members: BTreeSet<&'static str>,
  }

  impl FixedGroupFixture {
    fn new(members: impl IntoIterator<Item = &'static str>) -> Self {
      Self {
        members: members.into_iter().collect(),
      }
    }

    fn started_members(&self) -> BTreeSet<&'static str> {
      let _ = &self.members;
      BTreeSet::new()
    }
  }

  #[test]
  fn fixed_group_fans_out_once_per_identity() {
    let group = FixedGroupFixture::new([
      "wss://relay.example",
      "wss://relay.example",
      "wss://other.example",
    ]);

    assert_eq!(
      group.started_members(),
      BTreeSet::from(["wss://relay.example", "wss://other.example"]),
      "first polling must start exactly one child for each normalized identity",
    );
  }

  #[test]
  fn merge_retains_relay_tag_and_terminal_outcome() {
    assert!(
      false,
      "group children must retain their originating relay and terminal outcome",
    );
  }

  #[test]
  fn default_request_forwards_eose_then_completes_after_grace() {
    assert!(
      false,
      "the first EOSE must remain observable before the group grace deadline completes",
    );
  }

  #[test]
  fn fixed_empty_operations_complete_without_items() {
    assert!(
      false,
      "a fixed empty group must complete without creating a synthetic outcome",
    );
  }
}
