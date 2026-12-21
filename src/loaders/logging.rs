use std::sync::Arc;

use crate::logger::{Debugger, LogValue, logger};

pub type LoaderLog = Arc<dyn LoaderLogger>;

pub trait LoaderLogger: Send + Sync + 'static {
  fn extend(&self, namespace: &str) -> LoaderLog;
  fn log(&self, args: &[LogValue<'_>]);
}

impl LoaderLogger for Debugger {
  fn extend(&self, namespace: &str) -> LoaderLog {
    Arc::new(self.extend(namespace))
  }

  fn log(&self, args: &[LogValue<'_>]) {
    self.log(args)
  }
}

pub(super) fn base(parent: Option<&LoaderLog>, name: &str) -> LoaderLog {
  parent.map_or_else(
    || Arc::new(logger().extend(name)) as LoaderLog,
    |log| log.extend(name),
  )
}
