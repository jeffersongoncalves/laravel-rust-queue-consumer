//! A `hub` queue driver for Laravel for Rust.
//!
//! Dispatching to the `hub` connection POSTs the job to a queue hub (`<hub>/api/jobs`, with the
//! `X-Laravel-Queue-Token` header) instead of storing it. The hub runs the job when it's due by
//! starting the app as `<app> queue:work hub --max-jobs=1` with the job in
//! `QUEUE_CONSUMER_PAYLOAD` (base64), `QUEUE_CONSUMER_QUEUE` and `QUEUE_CONSUMER_ATTEMPTS`: the
//! driver hands that one job to the worker. A released job goes back to the hub with its delay;
//! a job that fails for good lands in the app's failed jobs, as with any driver.

use std::sync::Mutex;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use laravel::config::queue::{ConnectionConfig, Queue};
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::http::client::PendingRequest;
use laravel::queue::{Driver, Reservation, ReservedJob};
use serde_json::json;

/// Package config, read from `QUEUE_CONSUMER_*` env vars.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueConsumerConfig {
    /// `QUEUE_CONSUMER_HUB_URL`.
    pub hub_url: Option<String>,
    /// `QUEUE_CONSUMER_TOKEN`, sent as `X-Laravel-Queue-Token`.
    pub token: String,
    /// `QUEUE_CONSUMER_SLUG`, default the working directory's name: which app the hub runs.
    pub slug: String,
    /// `QUEUE_CONSUMER_TIMEOUT` (seconds), default 5.
    pub timeout: Duration,
}

impl Default for QueueConsumerConfig {
    fn default() -> Self {
        Self {
            hub_url: None,
            token: String::new(),
            slug: working_dir()
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or_default()
                .to_owned(),
            timeout: Duration::from_secs(5),
        }
    }
}

fn working_dir() -> String {
    std::env::current_dir()
        .map(|dir| dir.display().to_string())
        .unwrap_or_default()
}

/// The job the hub handed to this process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incoming {
    pub queue: Option<String>,
    pub payload: String,
    pub attempts: u32,
}

impl Incoming {
    /// From `QUEUE_CONSUMER_PAYLOAD` (base64), `QUEUE_CONSUMER_QUEUE` and
    /// `QUEUE_CONSUMER_ATTEMPTS` (default 1); `None` without a decodable payload.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let payload = STANDARD.decode(var("QUEUE_CONSUMER_PAYLOAD")?).ok()?;
        Some(Self {
            queue: var("QUEUE_CONSUMER_QUEUE"),
            payload: String::from_utf8(payload).ok()?,
            attempts: var("QUEUE_CONSUMER_ATTEMPTS")
                .and_then(|n| n.parse().ok())
                .unwrap_or(1),
        })
    }
}

/// The `hub` driver.
#[derive(Debug)]
pub struct HubDriver {
    config: QueueConsumerConfig,
    incoming: Mutex<Option<Incoming>>,
}

impl HubDriver {
    /// A driver that hands out the job from the environment, if any.
    #[must_use]
    pub fn new(config: QueueConsumerConfig) -> Self {
        Self::with_incoming(config, Incoming::from_env())
    }

    #[must_use]
    pub fn with_incoming(config: QueueConsumerConfig, incoming: Option<Incoming>) -> Self {
        Self {
            config,
            incoming: Mutex::new(incoming),
        }
    }
}

/// POST the job to the hub, retrying connection errors.
async fn send_to_hub(
    config: &QueueConsumerConfig,
    queue: &str,
    payload: &str,
    delay: Duration,
) -> laravel::Result<()> {
    let Some(hub) = config.hub_url.as_deref().filter(|url| !url.is_empty()) else {
        return Err(laravel::Error::msg("QUEUE_CONSUMER_HUB_URL is not set"));
    };
    let response = PendingRequest::new()
        .base_url(hub.trim_end_matches('/'))
        .header("X-Laravel-Queue-Token", &config.token)
        .timeout(config.timeout)
        .accept_json()
        .post("/api/jobs")
        .json(json!({
            "slug": config.slug,
            "path": working_dir(),
            "queue": queue,
            "delay": delay.as_secs(),
            "payload": payload,
        }))
        .retry(3, Duration::from_millis(100))
        .send()
        .await
        .map_err(|e| laravel::Error::msg(e.to_string()))?;
    if response.failed() {
        return Err(laravel::Error::msg(format!(
            "The queue hub refused the job ({}): {}",
            response.status(),
            response.text()
        )));
    }
    Ok(())
}

impl Driver for HubDriver {
    type Job = HubJob;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        send_to_hub(&self.config, queue, &payload, delay).await
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<HubJob>> {
        let incoming = self.incoming.lock().ok().and_then(|mut slot| slot.take());
        Ok(incoming.map(|job| HubJob {
            queue: job
                .queue
                .or_else(|| queues.first().cloned())
                .unwrap_or_else(|| "default".into()),
            payload: job.payload,
            attempts: job.attempts,
            config: self.config.clone(),
        }))
    }

    /// The hub owns the jobs; nothing to clear here.
    async fn clear(&self, _queue: &str) -> laravel::Result<u64> {
        Ok(0)
    }
}

/// The job the hub handed in.
#[derive(Debug)]
pub struct HubJob {
    queue: String,
    payload: String,
    attempts: u32,
    config: QueueConsumerConfig,
}

impl ReservedJob for HubJob {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        Ok(Reservation::Held)
    }

    async fn delete(&self) -> laravel::Result<Reservation> {
        Ok(Reservation::Held)
    }

    /// Hand the job back to the hub with its delay.
    async fn release(&self, delay: Duration) -> laravel::Result<Reservation> {
        send_to_hub(&self.config, &self.queue, &self.payload, delay).await?;
        Ok(Reservation::Held)
    }
}

/// Reads `QUEUE_CONSUMER_*`, adds a `hub` queue connection (unless the app defined one) and
/// registers the `hub` driver.
pub struct QueueConsumerServiceProvider;

impl ServiceProvider for QueueConsumerServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        let defaults = QueueConsumerConfig::default();
        config.set(QueueConsumerConfig {
            hub_url: env
                .get::<String>("QUEUE_CONSUMER_HUB_URL")
                .filter(|url| !url.is_empty()),
            token: env.get("QUEUE_CONSUMER_TOKEN").unwrap_or_default(),
            slug: env
                .get::<String>("QUEUE_CONSUMER_SLUG")
                .filter(|slug| !slug.is_empty())
                .unwrap_or(defaults.slug),
            timeout: env
                .get::<u64>("QUEUE_CONSUMER_TIMEOUT")
                .map_or(defaults.timeout, Duration::from_secs),
        });
        let queue = config.section_mut::<Queue>();
        if !queue.connections.contains_key("hub") {
            queue.add_connection("hub", ConnectionConfig::custom("hub"));
        }
    }

    fn register(&self, app: &mut Registrar) {
        let config = app.config().section::<QueueConsumerConfig>().clone();
        app.queue().extend("hub", move |_app, _connection| {
            let config = config.clone();
            async move { Ok(HubDriver::new(config)) }
        });
    }
}
