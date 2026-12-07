![Laravel Rust Queue Consumer](banners/laravel-rust-queue-consumer.png)

# Laravel Rust Queue Consumer

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-rust-queue-consumer?style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-consumer/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-rust-queue-consumer/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-consumer/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-rust-queue-consumer?style=flat-square)](LICENSE.md)

A `hub` queue driver for [Laravel for Rust](https://laravel.com/rust): jobs dispatched to the `hub` connection are POSTed to a queue hub instead of a database, Redis or SQS. The hub keeps them, and runs each one when it's due by starting the app once for that job.

- **Push:** `POST <hub>/api/jobs` with `X-Laravel-Queue-Token` and `{slug, path, queue, delay, payload}`, retrying connection errors.
- **Run:** the hub starts `<app> queue:work hub --max-jobs=1` with the job in `QUEUE_CONSUMER_PAYLOAD` (base64), `QUEUE_CONSUMER_QUEUE` and `QUEUE_CONSUMER_ATTEMPTS`; the driver hands that job to the worker, so middleware, tries, backoff and events work as with any driver.
- **Release:** a released job goes back to the hub with its delay. A job that fails for good lands in the app's failed jobs.

Rust port of [jeffersongoncalves/laravel-queue-consumer](https://github.com/jeffersongoncalves/laravel-queue-consumer). The PHP package's session carrying (`queue-consumer.session`) isn't ported: Rust jobs carry what they need in their own fields.

> Laravel for Rust is in beta (0.x). This crate follows it and may break with it until 1.0.

## Installation

```toml
[dependencies]
laravel-rust-queue-consumer = { git = "https://github.com/jeffersongoncalves/laravel-rust-queue-consumer" }
```

```rust
providers.add(laravel_rust_queue_consumer::QueueConsumerServiceProvider);
```

The provider adds a `hub` queue connection (unless the app configured one) and registers the `hub` driver. Use it with `QUEUE_CONNECTION=hub`, or for some jobs only with `.on_connection("hub")`.

| Env | Default | |
|---|---|---|
| `QUEUE_CONSUMER_HUB_URL` | unset | The hub's base URL. Pushing fails without it |
| `QUEUE_CONSUMER_TOKEN` | empty | Sent as `X-Laravel-Queue-Token` |
| `QUEUE_CONSUMER_SLUG` | working directory name | Which app the hub runs |
| `QUEUE_CONSUMER_TIMEOUT` | `5` | Seconds per hub request |

## Usage

```rust
laravel::queue::dispatch(SendInvoice { order_id }).on_connection("hub").await?;
```

What the hub runs for each job:

```bash
QUEUE_CONSUMER_PAYLOAD=<base64 payload> QUEUE_CONSUMER_QUEUE=emails QUEUE_CONSUMER_ATTEMPTS=1 \
  ./shop queue:work hub --max-jobs=1
```

`HubDriver::with_incoming(config, Some(Incoming { .. }))` builds the driver by hand, for tests or another way to hand jobs in.

## Errors

A push fails (and so does the dispatch) when `QUEUE_CONSUMER_HUB_URL` isn't set, when the hub can't be reached after the retries, or when it answers with an error status; the message carries the hub's status and body.

## Testing

```bash
cargo test
```

## License

The MIT License (MIT). See [LICENSE](LICENSE.md).
