use crate::config::{BackpressurePolicy, SinkConfig};
use crate::generated::spec_contract::{
    DEFAULT_BASE_DELAY_MS, DEFAULT_BATCH_SIZE, DEFAULT_BLOCK_TIMEOUT_MS, DEFAULT_COMPRESSION,
    DEFAULT_FLUSH_INTERVAL_MS, DEFAULT_MAX_DELAY_MS, DEFAULT_MAX_QUEUE_SIZE, DEFAULT_MAX_RETRIES,
    DEFAULT_NDJSON, DEFAULT_TIMEOUT_MS,
};
use crate::sink;
use crate::sinks::httpbatch::HttpBatchSinkConfig;
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

struct BatchBuffer {
    events: VecDeque<String>,
    closed: bool,
    first_buffered_at: Option<Instant>,
    dropped_events: usize,
    dropped_on_overflow: usize,
    dropped_on_delivery_failure: usize,
    last_flush_failed: bool,
}

impl BatchBuffer {
    fn restore_failed_batch(
        &mut self,
        batch: Vec<String>,
        max_queue_size: usize,
        overflow_policy: &BackpressurePolicy,
    ) -> usize {
        if batch.is_empty() {
            return 0;
        }
        let mut combined = VecDeque::with_capacity(batch.len() + self.events.len());
        combined.extend(batch);
        combined.extend(self.events.drain(..));
        let dropped = if combined.len() > max_queue_size {
            let excess = combined.len() - max_queue_size;
            match overflow_policy {
                BackpressurePolicy::DropNewest | BackpressurePolicy::Error => {
                    combined.truncate(max_queue_size);
                }
                BackpressurePolicy::DropOldest | BackpressurePolicy::Block => {
                    for _ in 0..excess {
                        combined.pop_front();
                    }
                }
            }
            excess
        } else {
            0
        };
        self.events = combined;
        if !self.events.is_empty() && self.first_buffered_at.is_none() {
            self.first_buffered_at = Some(Instant::now());
        }
        if dropped > 0 {
            self.dropped_events += dropped;
            self.dropped_on_delivery_failure += dropped;
        }
        self.last_flush_failed = true;
        dropped
    }
}

/// Stateful HTTP batch sink that buffers events and flushes on batch size or flush interval.
pub struct HttpBatchSink {
    sink_config: SinkConfig,
    batch_size: usize,
    flush_interval_ms: u64,
    base_delay_ms: u64,
    max_delay_ms: u64,
    max_queue_size: usize,
    overflow_policy: BackpressurePolicy,
    block_timeout_ms: u64,
    state: Arc<(Mutex<BatchBuffer>, Condvar)>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl HttpBatchSink {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self::from_config(HttpBatchSinkConfig::new(endpoint))
    }

    pub fn from_config(config: HttpBatchSinkConfig) -> Self {
        let sink_config = SinkConfig::HttpBatch {
            endpoint: config.endpoint,
            api_key: config.api_key,
            basic_username: config.basic_username,
            basic_password: config.basic_password,
            insecure: config.insecure,
            timeout_ms: config.timeout_ms,
            max_batch_bytes: config.max_batch_bytes,
            max_retries: DEFAULT_MAX_RETRIES,
            enable_compression: DEFAULT_COMPRESSION,
            ndjson: DEFAULT_NDJSON,
            headers: std::collections::BTreeMap::new(),
        };
        Self::with_options(sink_config, DEFAULT_BATCH_SIZE, DEFAULT_FLUSH_INTERVAL_MS)
    }

    pub fn with_options(
        sink_config: SinkConfig,
        batch_size: usize,
        flush_interval_ms: u64,
    ) -> Self {
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            DEFAULT_BASE_DELAY_MS,
            DEFAULT_MAX_DELAY_MS,
            DEFAULT_MAX_QUEUE_SIZE,
            BackpressurePolicy::DropOldest,
            DEFAULT_BLOCK_TIMEOUT_MS,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn with_all_options(
        sink_config: SinkConfig,
        batch_size: usize,
        flush_interval_ms: u64,
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_queue_size: usize,
        overflow_policy: BackpressurePolicy,
        block_timeout_ms: u64,
    ) -> Self {
        let batch_size = batch_size.max(1);
        let max_queue_size = max_queue_size.max(1);
        let state = Arc::new((
            Mutex::new(BatchBuffer {
                events: VecDeque::new(),
                closed: false,
                first_buffered_at: None,
                dropped_events: 0,
                dropped_on_overflow: 0,
                dropped_on_delivery_failure: 0,
                last_flush_failed: false,
            }),
            Condvar::new(),
        ));

        let worker = if batch_size > 1 && flush_interval_ms > 0 {
            let state_clone = Arc::clone(&state);
            let sink_clone = sink_config.clone();
            let interval = Duration::from_millis(flush_interval_ms);
            let worker_policy = overflow_policy.clone();
            Some(thread::spawn(move || {
                let (lock, cvar) = &*state_clone;
                let mut guard = lock.lock().unwrap();
                loop {
                    if guard.closed {
                        break;
                    }
                    if guard.events.is_empty() {
                        guard = cvar.wait(guard).unwrap();
                        continue;
                    }
                    let start = guard.first_buffered_at.unwrap_or_else(Instant::now);
                    let elapsed = start.elapsed();
                    if elapsed >= interval {
                        let batch: Vec<String> = guard.events.drain(..).collect();
                        guard.first_buffered_at = None;
                        cvar.notify_all();
                        drop(guard);
                        let res = sink::write_batch_sink_with_delays(
                            &sink_clone,
                            &batch,
                            None,
                            base_delay_ms,
                            max_delay_ms,
                        );
                        guard = lock.lock().unwrap();
                        if res.is_err() {
                            guard.restore_failed_batch(batch, max_queue_size, &worker_policy);
                            guard.first_buffered_at = Some(Instant::now());
                        } else {
                            guard.last_flush_failed = false;
                        }
                    } else {
                        let remaining = interval - elapsed;
                        let (next_guard, _) = cvar.wait_timeout(guard, remaining).unwrap();
                        guard = next_guard;
                    }
                }
            }))
        } else {
            None
        };

        Self {
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms: block_timeout_ms.max(1),
            state,
            worker: Mutex::new(worker),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rebuild_with(
        self,
        sink_config: SinkConfig,
        batch_size: usize,
        flush_interval_ms: u64,
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_queue_size: usize,
        overflow_policy: BackpressurePolicy,
        block_timeout_ms: u64,
    ) -> Self {
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_batch_size(self, batch_size: usize) -> Self {
        let sink_config = self.sink_config.clone();
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_flush_interval_ms(self, flush_interval_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_base_delay_ms(self, base_delay_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_max_delay_ms(self, max_delay_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_max_queue_size(self, max_queue_size: usize) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_overflow_policy(self, overflow_policy: BackpressurePolicy) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_block_timeout_ms(self, block_timeout_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_max_retries(self, max_retries: u32) -> Self {
        let mut sink_config = self.sink_config.clone();
        if let SinkConfig::HttpBatch {
            max_retries: ref mut mr,
            ..
        } = sink_config
        {
            *mr = max_retries;
        }
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_compression(self, enable_compression: bool) -> Self {
        let mut sink_config = self.sink_config.clone();
        if let SinkConfig::HttpBatch {
            enable_compression: ref mut ec,
            ..
        } = sink_config
        {
            *ec = enable_compression;
        }
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_ndjson(self, ndjson: bool) -> Self {
        let mut sink_config = self.sink_config.clone();
        if let SinkConfig::HttpBatch {
            ndjson: ref mut n, ..
        } = sink_config
        {
            *n = ndjson;
        }
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn with_timeout_ms(self, timeout_ms: u64) -> Self {
        let mut sink_config = self.sink_config.clone();
        if let SinkConfig::HttpBatch {
            timeout_ms: ref mut tm,
            ..
        } = sink_config
        {
            *tm = timeout_ms.max(1);
        } else {
            let _ = DEFAULT_TIMEOUT_MS;
        }
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let max_queue_size = self.max_queue_size;
        let overflow_policy = self.overflow_policy.clone();
        let block_timeout_ms = self.block_timeout_ms;
        self.rebuild_with(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
            max_queue_size,
            overflow_policy,
            block_timeout_ms,
        )
    }

    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    pub fn flush_interval_ms(&self) -> u64 {
        self.flush_interval_ms
    }

    pub fn base_delay_ms(&self) -> u64 {
        self.base_delay_ms
    }

    pub fn max_delay_ms(&self) -> u64 {
        self.max_delay_ms
    }

    pub fn timeout_ms(&self) -> u64 {
        match &self.sink_config {
            SinkConfig::HttpBatch { timeout_ms, .. } => *timeout_ms,
            _ => DEFAULT_TIMEOUT_MS,
        }
    }

    pub fn max_retries(&self) -> u32 {
        match &self.sink_config {
            SinkConfig::HttpBatch { max_retries, .. } => *max_retries,
            _ => DEFAULT_MAX_RETRIES,
        }
    }

    pub fn max_queue_size(&self) -> usize {
        self.max_queue_size
    }

    pub fn queue_size(&self) -> usize {
        let (lock, _) = &*self.state;
        lock.lock().unwrap().events.len()
    }

    pub fn dropped_events(&self) -> usize {
        let (lock, _) = &*self.state;
        lock.lock().unwrap().dropped_events
    }

    pub fn dropped_on_overflow(&self) -> usize {
        let (lock, _) = &*self.state;
        lock.lock().unwrap().dropped_on_overflow
    }

    pub fn dropped_on_delivery_failure(&self) -> usize {
        let (lock, _) = &*self.state;
        lock.lock().unwrap().dropped_on_delivery_failure
    }

    pub fn write(&self, encoded: &str) -> io::Result<()> {
        if self.batch_size <= 1 {
            {
                let (lock, _) = &*self.state;
                if lock.lock().unwrap().closed {
                    return Err(io::Error::other("httpbatch sink is closed"));
                }
            }
            let batch = vec![encoded.to_string()];
            if let Err(err) = sink::write_batch_sink_with_delays(
                &self.sink_config,
                &batch,
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            ) {
                let (lock, cvar) = &*self.state;
                let mut guard = lock.lock().unwrap();
                guard.restore_failed_batch(batch, self.max_queue_size, &self.overflow_policy);
                cvar.notify_all();
                return Err(err);
            }
            return Ok(());
        }
        let batch_to_send = {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().unwrap();
            if guard.closed {
                return Err(io::Error::other("httpbatch sink is closed"));
            }
            if guard.events.len() >= self.max_queue_size {
                match self.overflow_policy {
                    BackpressurePolicy::DropNewest => {
                        guard.dropped_events += 1;
                        guard.dropped_on_overflow += 1;
                        None
                    }
                    BackpressurePolicy::DropOldest => {
                        guard.events.pop_front();
                        guard.dropped_events += 1;
                        guard.dropped_on_overflow += 1;
                        guard.events.push_back(encoded.to_string());
                        guard.last_flush_failed = false;
                        if guard.first_buffered_at.is_none() {
                            guard.first_buffered_at = Some(Instant::now());
                        }
                        if guard.events.len() >= self.batch_size {
                            guard.first_buffered_at = None;
                            cvar.notify_all();
                            Some(guard.events.drain(..).collect::<Vec<_>>())
                        } else {
                            cvar.notify_all();
                            None
                        }
                    }
                    BackpressurePolicy::Error => {
                        guard.dropped_events += 1;
                        guard.dropped_on_overflow += 1;
                        return Err(io::Error::other("httpbatch buffer is full"));
                    }
                    BackpressurePolicy::Block => {
                        let deadline =
                            Instant::now() + Duration::from_millis(self.block_timeout_ms);
                        while guard.events.len() >= self.max_queue_size && !guard.closed {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                break;
                            }
                            let (next_guard, _) = cvar.wait_timeout(guard, remaining).unwrap();
                            guard = next_guard;
                        }
                        if guard.closed || guard.events.len() >= self.max_queue_size {
                            guard.dropped_events += 1;
                            guard.dropped_on_overflow += 1;
                            None
                        } else {
                            if guard.events.is_empty() {
                                guard.first_buffered_at = Some(Instant::now());
                            }
                            guard.events.push_back(encoded.to_string());
                            guard.last_flush_failed = false;
                            if guard.events.len() >= self.batch_size {
                                guard.first_buffered_at = None;
                                cvar.notify_all();
                                Some(guard.events.drain(..).collect::<Vec<_>>())
                            } else {
                                cvar.notify_all();
                                None
                            }
                        }
                    }
                }
            } else {
                if guard.events.is_empty() {
                    guard.first_buffered_at = Some(Instant::now());
                }
                guard.events.push_back(encoded.to_string());
                guard.last_flush_failed = false;
                if guard.events.len() >= self.batch_size {
                    guard.first_buffered_at = None;
                    cvar.notify_all();
                    Some(guard.events.drain(..).collect::<Vec<_>>())
                } else {
                    cvar.notify_all();
                    None
                }
            }
        };
        if let Some(batch) = batch_to_send {
            if let Err(err) = sink::write_batch_sink_with_delays(
                &self.sink_config,
                &batch,
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            ) {
                let (lock, cvar) = &*self.state;
                let mut guard = lock.lock().unwrap();
                guard.restore_failed_batch(batch, self.max_queue_size, &self.overflow_policy);
                cvar.notify_all();
                return Err(err);
            }
        }
        Ok(())
    }

    pub fn flush(&self) -> io::Result<()> {
        let batch = {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().unwrap();
            guard.first_buffered_at = None;
            let drained: Vec<String> = guard.events.drain(..).collect();
            if !drained.is_empty() {
                cvar.notify_all();
            }
            drained
        };
        if !batch.is_empty() {
            if let Err(err) = sink::write_batch_sink_with_delays(
                &self.sink_config,
                &batch,
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            ) {
                let (lock, cvar) = &*self.state;
                let mut guard = lock.lock().unwrap();
                guard.restore_failed_batch(batch, self.max_queue_size, &self.overflow_policy);
                cvar.notify_all();
                return Err(err);
            }
            let (lock, _) = &*self.state;
            lock.lock().unwrap().last_flush_failed = false;
        }
        Ok(())
    }

    pub fn close(&self) -> io::Result<()> {
        {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().unwrap();
            guard.closed = true;
            cvar.notify_all();
        }
        if let Ok(mut worker) = self.worker.lock() {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
        self.flush()
    }
}

impl Drop for HttpBatchSink {
    fn drop(&mut self) {
        let should_flush = {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().unwrap();
            let was_closed = guard.closed;
            let last_failed = guard.last_flush_failed;
            guard.closed = true;
            cvar.notify_all();
            !was_closed && !last_failed && !guard.events.is_empty()
        };
        if let Ok(mut worker) = self.worker.lock() {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
        if should_flush {
            let _ = self.flush();
        }
    }
}
