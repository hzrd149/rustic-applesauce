use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore, broadcast, oneshot};
use tokio_util::sync::CancellationToken;

use super::{Load, LoadStream, LoaderError, Stage, read};
use crate::rx::{self, ObservableExt, Subject, rx_rust::observable::Observable as _};

pub type Covers<I> = Arc<dyn Fn(&I, &I) -> bool + Send + Sync>;
type Matcher<I, O> = Arc<dyn Fn(&I, &O) -> bool + Send + Sync>;
type OutputOperator<O> = Arc<dyn Fn(Load<O>) -> Load<O> + Send + Sync>;
type BatchResult<O> = Result<Arc<O>, LoaderError>;

#[derive(Clone)]
pub struct InflightOptions<I> {
  pub key: Arc<dyn Fn(&I) -> String + Send + Sync>,
  pub covers: Covers<I>,
}

impl<I> InflightOptions<I> {
  pub fn new(
    key: impl Fn(&I) -> String + Send + Sync + 'static,
    covers: impl Fn(&I, &I) -> bool + Send + Sync + 'static,
  ) -> Self {
    Self {
      key: Arc::new(key),
      covers: Arc::new(covers),
    }
  }
}

#[derive(Clone)]
pub struct BatchLoaderOptions {
  pub buffer_time: Duration,
  pub buffer_size: usize,
  pub max_concurrent_batches: usize,
  pub max_pending_batches: usize,
  pub result_capacity: usize,
  pub signal: CancellationToken,
}

impl Default for BatchLoaderOptions {
  fn default() -> Self {
    Self {
      buffer_time: Duration::from_millis(200),
      buffer_size: 200,
      max_concurrent_batches: 4,
      max_pending_batches: 256,
      result_capacity: 4096,
      signal: CancellationToken::new(),
    }
  }
}

#[derive(Clone)]
pub struct Loader<I, O> {
  load: Arc<dyn Fn(I) -> Load<O> + Send + Sync>,
  stop: Arc<dyn Fn() + Send + Sync>,
}

impl<I, O> Loader<I, O> {
  pub fn load(&self, input: impl Into<I>) -> Load<O> {
    (self.load)(input.into())
  }

  pub fn stop(&self) {
    (self.stop)()
  }

  pub(super) fn new(
    load: impl Fn(I) -> Load<O> + Send + Sync + 'static,
    stop: impl Fn() + Send + Sync + 'static,
  ) -> Self {
    Self {
      load: Arc::new(load),
      stop: Arc::new(stop),
    }
  }
}

struct Batch<I, O> {
  ready: Notify,
  admitted: Notify,
  state: Mutex<BatchState<I, O>>,
}

struct BatchState<I, O> {
  inputs: Vec<I>,
  keys: HashMap<String, usize>,
  open: bool,
  replay: Option<Vec<Arc<O>>>,
  sender: Option<broadcast::Sender<BatchResult<O>>>,
}

impl<I, O> BatchState<I, O> {
  fn sender(&self) -> &broadcast::Sender<BatchResult<O>> {
    self.sender.as_ref().expect("a live batch has a sender")
  }

  fn push(&mut self, input: I, key: Option<String>) {
    if let Some(key) = key {
      self.keys.entry(key).or_insert(self.inputs.len());
    }
    self.inputs.push(input);
  }
}

struct Engine<I, O> {
  options: BatchLoaderOptions,
  batches: Mutex<VecDeque<Arc<Batch<I, O>>>>,
  capacity: Arc<Semaphore>,
  upstream: Stage<I, O>,
  output: Option<OutputOperator<O>>,
  inflight: Option<InflightOptions<I>>,
  matcher: Matcher<I, O>,
}

type Receipt<O> = (Vec<Arc<O>>, broadcast::Receiver<BatchResult<O>>);

impl<I: Clone + Send + Sync + 'static, O: Clone + Send + Sync + 'static> Engine<I, O> {
  fn register(self: &Arc<Self>, input: I) -> Result<Receipt<O>, LoaderError> {
    let key = self.inflight.as_ref().map(|options| (options.key)(&input));
    let mut batches = self.batches.lock();
    let opts = &self.options;

    // Subscribe and copy the delivered prefix under one lock so no result can
    // be missed or delivered twice across the join boundary.
    if let (Some(options), Some(key)) = (&self.inflight, &key) {
      for batch in batches.iter() {
        let state = batch.state.lock();
        if !state.open
          && let Some(values) = &state.replay
          && let Some(index) = state.keys.get(key)
          && (options.covers)(&state.inputs[*index], &input)
        {
          return Ok((values.clone(), state.sender().subscribe()));
        }
      }
    }

    if let Some(batch) = batches.back()
      && let mut state = batch.state.lock()
      && state.open
    {
      state.push(input, key);
      if state.inputs.len() == opts.buffer_size {
        state.open = false;
        batch.ready.notify_one();
      }
      return Ok((Vec::new(), state.sender().subscribe()));
    }

    // Include asynchronous output operators that outlive their upstream slot.
    let permit = self
      .capacity
      .clone()
      .try_acquire_owned()
      .map_err(|_| LoaderError::Saturated)?;
    let (sender, receiver) = broadcast::channel(opts.result_capacity);
    let mut state = BatchState {
      inputs: Vec::new(),
      keys: HashMap::new(),
      open: opts.buffer_size > 1,
      replay: self.inflight.as_ref().map(|_| Vec::new()),
      sender: Some(sender),
    };
    state.push(input, key);
    let batch = Arc::new(Batch {
      ready: Notify::new(),
      admitted: Notify::new(),
      state: Mutex::new(state),
    });
    batches.push_back(batch.clone());
    if batches.len() <= opts.max_concurrent_batches {
      batch.admitted.notify_one();
    }

    let engine = self.clone();
    tokio::spawn(async move {
      let _permit = permit;
      let signal = &engine.options.signal;
      tokio::select! {
        biased;
        () = signal.cancelled() => {}
        () = engine.run(&batch) => {}
      }
      engine.retire(&mut engine.batches.lock(), &batch);
    });
    Ok((Vec::new(), receiver))
  }

  // The first N entries own the slots. Assign the next slot while holding
  // the queue lock so the executor cannot reorder waiting subscriptions.
  fn retire(&self, batches: &mut VecDeque<Arc<Batch<I, O>>>, batch: &Arc<Batch<I, O>>) {
    if let Some(index) = batches
      .iter()
      .position(|current| Arc::ptr_eq(current, batch))
    {
      batches.remove(index);
      let slots = self.options.max_concurrent_batches;
      if index < slots
        && let Some(next) = batches.get(slots - 1)
      {
        next.admitted.notify_one();
      }
    }
  }

  async fn abandoned(&self, batch: &Arc<Batch<I, O>>) {
    let sender = batch.state.lock().sender().clone();
    loop {
      {
        // A waiter may have joined between the close notification and
        // reacquiring the registry. Check and retire under the same lock.
        let mut batches = self.batches.lock();
        if sender.receiver_count() == 0 {
          self.retire(&mut batches, batch);
          return;
        }
      }
      sender.closed().await;
    }
  }

  async fn run(&self, batch: &Arc<Batch<I, O>>) {
    if self.options.buffer_size > 1 {
      tokio::select! {
        () = self.abandoned(batch) => return,
        () = batch.ready.notified() => {}
        () = tokio::time::sleep(self.options.buffer_time) => {}
      }
    }

    // A queued batch may be joined while waiting for a slot. Once admitted,
    // a warm request runs to completion to populate any associated store.
    let inputs = {
      let mut state = batch.state.lock();
      state.open = false;
      state.inputs.clone()
    };
    tokio::select! {
      biased;
      () = self.abandoned(batch) => return,
      () = batch.admitted.notified() => {}
    };
    let Some(output) = &self.output else {
      return self.publish(batch, read((self.upstream)(inputs))).await;
    };

    // An output operator can subscribe more than once. Attach every branch
    // before connecting even a synchronous upstream to the shared input.
    let input = Subject::<O, LoaderError>::shared();
    let results = rx::primed(read(output(input.clone().into_cloneable_boxed())));
    let (release, finished) = oneshot::channel();
    let _connection = (self.upstream)(inputs)
      .do_finally(move || {
        let _ = release.send(());
      })
      .subscribe(input);

    // A short output completes its consumers without cancelling warm work.
    // A long one can finish storing values after another request is admitted.
    tokio::join!(self.publish(batch, results), async {
      let _ = finished.await;
      self.retire(&mut self.batches.lock(), batch);
    });
  }

  async fn publish(&self, batch: &Arc<Batch<I, O>>, mut source: LoadStream<O>) {
    while let Some(item) = source.next().await {
      let item = item.map(Arc::new);
      let mut state = batch.state.lock();
      if let (Ok(value), Some(prefix)) = (&item, &mut state.replay) {
        if prefix.len() == self.options.result_capacity {
          // A partial replay cannot satisfy late joiners. Let them start
          // a fresh request while existing subscribers continue unaffected.
          state.replay = None;
        } else {
          prefix.push(value.clone());
        }
      }
      if item.is_err() {
        state.replay = None;
      }
      let _ = state.sender().send(item);
    }
    let mut state = batch.state.lock();
    state.replay = None;
    state.sender = None;
  }
}

pub fn batch_loader<I, O>(
  options: BatchLoaderOptions,
  upstream: impl Fn(Vec<I>) -> Load<O> + Send + Sync + 'static,
  matcher: impl Fn(&I, &O) -> bool + Send + Sync + 'static,
  inflight: Option<InflightOptions<I>>,
) -> Loader<I, O>
where
  I: Clone + Send + Sync + 'static,
  O: Clone + Send + Sync + 'static,
{
  make_loader(
    options,
    Arc::new(upstream),
    Arc::new(matcher),
    None,
    inflight,
  )
}

pub fn batch_loader_with_output<I, O>(
  options: BatchLoaderOptions,
  upstream: impl Fn(Vec<I>) -> Load<O> + Send + Sync + 'static,
  matcher: impl Fn(&I, &O) -> bool + Send + Sync + 'static,
  output: impl Fn(Load<O>) -> Load<O> + Send + Sync + 'static,
  inflight: Option<InflightOptions<I>>,
) -> Loader<I, O>
where
  I: Clone + Send + Sync + 'static,
  O: Clone + Send + Sync + 'static,
{
  make_loader(
    options,
    Arc::new(upstream),
    Arc::new(matcher),
    Some(Arc::new(output)),
    inflight,
  )
}

fn make_loader<I, O>(
  options: BatchLoaderOptions,
  upstream: Stage<I, O>,
  matcher: Matcher<I, O>,
  output: Option<OutputOperator<O>>,
  inflight: Option<InflightOptions<I>>,
) -> Loader<I, O>
where
  I: Clone + Send + Sync + 'static,
  O: Clone + Send + Sync + 'static,
{
  assert!(
    options.buffer_size > 0 && options.max_concurrent_batches > 0 && options.result_capacity > 0
  );
  let stop = options.signal.child_token();
  let life = Arc::new(stop.clone().drop_guard());
  let capacity = options
    .max_pending_batches
    .saturating_add(options.max_concurrent_batches)
    .min(Semaphore::MAX_PERMITS);
  let engine = Arc::new(Engine {
    options: BatchLoaderOptions {
      signal: stop.clone(),
      ..options
    },
    batches: Mutex::default(),
    capacity: Arc::new(Semaphore::new(capacity)),
    upstream,
    output,
    inflight,
    matcher,
  });
  Loader::new(
    move |input: I| {
      let engine = engine.clone();
      let life = life.clone();
      rx::try_cold(move || {
        let engine = engine.clone();
        let life = life.clone();
        let input = input.clone();
        // Register during subscription, before spawning the async reader.
        // Otherwise scheduler order becomes batch order for a synchronous burst.
        let receipt =
          (!engine.options.signal.is_cancelled()).then(|| engine.register(input.clone()));
        async_stream::try_stream! {
          let _life = life;
          if let Some(receipt) = receipt {
            let (prefix, mut receiver) = receipt?;
            for value in prefix {
              if (engine.matcher)(&input, &value) {
                yield (*value).clone();
              }
            }
            loop {
              let result = tokio::select! {
                biased;
                () = engine.options.signal.cancelled() => break,
                result = receiver.recv() => result,
              };
              let value = match result {
                Ok(item) => item,
                Err(broadcast::error::RecvError::Lagged(missed)) => {
                  Err(LoaderError::Lagged { missed })
                }
                Err(broadcast::error::RecvError::Closed) => break,
              }?;
              if (engine.matcher)(&input, &value) {
                yield (*value).clone();
              }
            }
          }
        }
      })
    },
    move || stop.cancel(),
  )
}
