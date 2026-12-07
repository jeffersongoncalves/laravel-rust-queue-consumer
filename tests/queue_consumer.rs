use std::time::Duration;

use laravel::config::Env;
use laravel::config::queue::{ConnectionConfig, Queue};
use laravel::http::client;
use laravel::queue::{Driver, ReservedJob};
use laravel::testing::prelude::*;
use laravel_rust_queue_consumer::{
    HubDriver, Incoming, QueueConsumerConfig, QueueConsumerServiceProvider,
};
use serde_json::{Value, json};

fn app() -> Application {
    Application::configure()
        .replace_env(Env::from_iter([
            ("QUEUE_CONSUMER_HUB_URL", "https://hub.test/"),
            ("QUEUE_CONSUMER_TOKEN", "secret"),
            ("QUEUE_CONSUMER_SLUG", "shop"),
        ]))
        .with_providers(|providers| {
            providers.add(QueueConsumerServiceProvider);
        })
        .create()
}

fn config() -> QueueConsumerConfig {
    QueueConsumerConfig {
        hub_url: Some("https://hub.test/".into()),
        token: "secret".into(),
        slug: "shop".into(),
        timeout: Duration::from_secs(5),
    }
}

#[tokio::test]
async fn pushes_jobs_and_releases_to_the_hub() {
    let app = app();
    app.scope(async || {
        let app_config = laravel::config::config();
        assert_eq!(app_config.section::<QueueConsumerConfig>().slug, "shop");
        assert!(matches!(
            app_config.section::<Queue>().connections.get("hub"),
            Some(ConnectionConfig::Custom(_))
        ));

        let http = client::fake().with("hub.test/api/jobs", json!({ "id": 7 }));
        let driver = HubDriver::with_incoming(config(), None);
        driver
            .push("emails", "{\"job\":1}".into(), Duration::from_secs(30))
            .await?;
        assert!(driver.reserve(&["default".into()]).await?.is_none());

        let sent = http.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].url(), "https://hub.test/api/jobs");
        assert_eq!(sent[0].header("x-laravel-queue-token"), Some("secret"));
        let body: Value = sent[0].json().unwrap();
        assert_eq!(body["slug"], "shop");
        assert_eq!(body["queue"], "emails");
        assert_eq!(body["delay"], 30);
        assert_eq!(body["payload"], "{\"job\":1}");
        Ok::<(), laravel::Error>(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hands_out_the_incoming_job_once() {
    let app = app();
    app.scope(async || {
        let http = client::fake().with("*", json!({ "id": 8 }));
        let driver = HubDriver::with_incoming(
            config(),
            Some(Incoming {
                queue: None,
                payload: "{\"job\":2}".into(),
                attempts: 3,
            }),
        );
        let job = driver.reserve(&["high".into()]).await?.expect("the job");
        assert_eq!(
            (job.queue(), job.payload(), job.attempts()),
            ("high", "{\"job\":2}", 3)
        );
        assert!(driver.reserve(&["high".into()]).await?.is_none());

        job.release(Duration::from_secs(10)).await?;
        let body: Value = http.sent()[0].json().unwrap();
        assert_eq!(
            (body["queue"].clone(), body["delay"].clone()),
            (json!("high"), json!(10))
        );
        Ok::<(), laravel::Error>(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn errors_without_a_hub_or_when_refused() {
    let app = app();
    app.scope(async || {
        let none = HubDriver::with_incoming(
            QueueConsumerConfig {
                hub_url: None,
                ..config()
            },
            None,
        );
        assert!(
            none.push("default", "{}".into(), Duration::ZERO)
                .await
                .is_err()
        );

        let _http = client::fake().with("*", client::response().status(401).body("bad token"));
        let error = HubDriver::with_incoming(config(), None)
            .push("default", "{}".into(), Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("bad token"), "{error}");
        Ok::<(), laravel::Error>(())
    })
    .await
    .unwrap();
}
