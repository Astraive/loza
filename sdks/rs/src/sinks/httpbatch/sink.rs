use crate::config::SinkConfig;
use crate::generated::spec_contract::{
    DEFAULT_BASE_DELAY_MS, DEFAULT_BATCH_SIZE, DEFAULT_COMPRESSION, DEFAULT_FLUSH_INTERVAL_MS,
    DEFAULT_MAX_DELAY_MS, DEFAULT_MAX_RETRIES, DEFAULT_NDJSON, DEFAULT_TIMEOUT_MS,
};
use crate::sink;
use crate::sinks::httpbatch::HttpBatchSinkConfig;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

struct BatchBuffer {
    events: Vec<String>,
    closed: bool,
    first_buffered_at: Option<Instant>,
}

/// Stateful HTTP batch sink that buffers events and flushes on batch size or flush interval.
pub struct HttpBatchSink {
    sink_config: SinkConfig,
    batch_size: usize,
    flush_interval_ms: u64,
    base_delay_ms: u64,
    max_delay_ms: u64,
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
        )
    }

    fn with_all_options(
        sink_config: SinkConfig,
        batch_size: usize,
        flush_interval_ms: u64,
        base_delay_ms: u64,
        max_delay_ms: u64,
    ) -> Self {
        let batch_size = batch_size.max(1);
        let state = Arc::new((
            Mutex::new(BatchBuffer {
                events: Vec::new(),
                closed: false,
                first_buffered_at: None,
            }),
            Condvar::new(),
        ));

        let worker = if batch_size > 1 && flush_interval_ms > 0 {
            let state_clone = Arc::clone(&state);
            let sink_clone = sink_config.clone();
            let interval = Duration::from_millis(flush_interval_ms);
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
                        let batch = std::mem::take(&mut guard.events);
                        guard.first_buffered_at = None;
                        drop(guard);
                        let _ = sink::write_batch_sink_with_delays(
                            &sink_clone,
                            &batch,
                            None,
                            base_delay_ms,
                            max_delay_ms,
                        );
                        guard = lock.lock().unwrap();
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
            state,
            worker: Mutex::new(worker),
        }
    }

    pub fn with_batch_size(self, batch_size: usize) -> Self {
        let sink_config = self.sink_config.clone();
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
        )
    }

    pub fn with_flush_interval_ms(self, flush_interval_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let base_delay_ms = self.base_delay_ms;
        let max_delay_ms = self.max_delay_ms;
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
        )
    }

    pub fn with_base_delay_ms(self, base_delay_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let max_delay_ms = self.max_delay_ms;
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
        )
    }

    pub fn with_max_delay_ms(self, max_delay_ms: u64) -> Self {
        let sink_config = self.sink_config.clone();
        let batch_size = self.batch_size;
        let flush_interval_ms = self.flush_interval_ms;
        let base_delay_ms = self.base_delay_ms;
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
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
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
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
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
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
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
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
        let _ = self.close();
        Self::with_all_options(
            sink_config,
            batch_size,
            flush_interval_ms,
            base_delay_ms,
            max_delay_ms,
        )
    }

    pub fn write(&self, encoded: &str) -> io::Result<()> {
        if self.batch_size <= 1 {
            return sink::write_batch_sink_with_delays(
                &self.sink_config,
                &[encoded.to_string()],
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            );
        }
        let batch_to_send = {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().unwrap();
            if guard.events.is_empty() {
                guard.first_buffered_at = Some(Instant::now());
            }
            guard.events.push(encoded.to_string());
            if guard.events.len() >= self.batch_size {
                guard.first_buffered_at = None;
                Some(std::mem::take(&mut guard.events))
            } else {
                cvar.notify_all();
                None
            }
        };
        if let Some(batch) = batch_to_send {
            sink::write_batch_sink_with_delays(
                &self.sink_config,
                &batch,
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            )?;
        }
        Ok(())
    }

    pub fn flush(&self) -> io::Result<()> {
        let batch = {
            let (lock, _) = &*self.state;
            let mut guard = lock.lock().unwrap();
            guard.first_buffered_at = None;
            std::mem::take(&mut guard.events)
        };
        if !batch.is_empty() {
            sink::write_batch_sink_with_delays(
                &self.sink_config,
                &batch,
                None,
                self.base_delay_ms,
                self.max_delay_ms,
            )?;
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
        let _ = self.close();
    }
}
