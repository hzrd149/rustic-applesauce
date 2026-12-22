use crate::{
  Event,
  common::helpers::match_mutes,
  rx::{ObservableExt, Rx},
  store::EventStore,
};

pub use crate::rx::{
  ChainableObservable, chainable,
  observable::{cast_event_stream, cast_timeline_stream},
};

pub fn filter_timeline_by_mutes(
  source: Rx<Vec<Event>>,
  store: &EventStore,
  user: impl Into<crate::helpers::ProfilePointer>,
) -> Rx<Vec<Event>> {
  source
    .combine_latest(store.mutes(user))
    .map(|(mut timeline, muted)| {
      if let Some(mutes) = muted {
        timeline.retain(|event| !match_mutes(&mutes, event));
      }
      timeline
    })
    .into_cloneable_boxed()
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    common::{
      casts::Note,
      models::tests::{ALICE, BOB, CAROL, by, event, probe, seeded, snapshot, tags},
    },
    helpers::{ProfilePointer, set_hidden_tags_cache},
    rx::of,
  };

  #[test]
  fn chainable_projects_nested_properties_and_switches_inner_streams() {
    let first = chainable(of(Some((10,)))).property(|item| item.0);
    assert_eq!(snapshot(first.observable), Some(10));
    let deep = chainable(of(Some((((10,),),))))
      .property(|item| item.0)
      .property(|item| item.0)
      .property(|item| item.0);
    assert_eq!(snapshot(deep.observable), Some(10));
    let nested = chainable(of(Some(((10,),))))
      .switch_property(|item| of(Some(item.0)))
      .property(|item| item.0);
    assert_eq!(snapshot(nested.observable), Some(10));
  }

  #[test]
  fn timeline_mutes_update_on_list_replacement_and_unlock() {
    let store = seeded(&[]);
    let muted = by(event(1, 1, &[]), BOB);
    let visible = by(event(2, 1, &[]), CAROL);
    let timeline = vec![muted, visible.clone()];
    let source =
      filter_timeline_by_mutes(of(timeline.clone()), &store, ProfilePointer::from(ALICE));
    let subscriptions = probe(source);
    assert_eq!(subscriptions.last(), timeline);
    let mute = event(3, 10000, &[&["p", BOB]]);
    store.add(mute.clone()).unwrap();
    assert!(snapshot(store.mutes(ALICE)).unwrap().pubkeys.contains(BOB));
    assert_eq!(subscriptions.last(), [visible]);
    let mut cached = store.get_cached_event(&mute.id).unwrap();
    set_hidden_tags_cache(&mut cached, tags(&[&["p", CAROL]])).unwrap();
    assert!(subscriptions.last().is_empty());
    store.add(event(4, 10000, &[])).unwrap();
    assert_eq!(subscriptions.last(), timeline);
  }

  #[test]
  fn common_cast_operators_filter_invalid_events_and_propagate_absence() {
    let store = seeded(&[]);
    let note = event(1, 1, &[]);
    let other = event(2, 7, &[]);
    let source = of(vec![other.clone(), note.clone()]);
    let cast = snapshot(cast_timeline_stream::<Note>(source, &store));
    assert_eq!(cast.len(), 1);
    assert_eq!(cast[0].event, note);
    assert_eq!(
      snapshot(cast_event_stream::<Note>(of(Some(note)), &store)),
      Some(cast[0].clone())
    );
    assert_eq!(
      snapshot(cast_event_stream::<Note>(of(Some(other)), &store)),
      None
    );
    assert_eq!(snapshot(cast_event_stream::<Note>(of(None), &store)), None);
  }
}
