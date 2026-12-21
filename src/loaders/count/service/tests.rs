use super::*;

#[tokio::test]
async fn service_teardown_ignores_late_notifications_and_preserves_a_replacement_metric() {
  let service =
    create_count_service(|_, _, _| crate::loaders::values(vec![]), Default::default()).unwrap();
  let listener = service.listener();
  let query = CountQuery {
    target: CountTarget {
      id: "one".into(),
      ..Default::default()
    },
    metric: REACTION_COUNT_METRIC.clone(),
  };
  let first = service.activate(query.clone());
  // Detach a retiring source before dropping its final subscription.
  service.0.registry.lock().active.remove(&query.key());
  let next = service.activate(query.clone());
  drop(first);
  assert!(Arc::ptr_eq(&next, &service.activate(query)));
  drop(next);
  service.stop();
  drop(service);
  assert_eq!(listener.0.strong_count(), 0);
  listener.route(vec!["wss://retired.test/".into()]);
  listener.report("answered", None, None);
  listener.stop();
}
