#[cfg(test)]
use crate::{client::Pulsar, executor::TokioExecutor};

/// Wrapper for the Tokio executor
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
#[cfg(test)]
pub async fn new_pulsar() -> Pulsar<TokioExecutor> {
    use log::LevelFilter;

    use crate::tests::TEST_LOGGER;

    let _result = log::set_logger(&TEST_LOGGER);
    log::set_max_level(LevelFilter::Debug);

    Pulsar::builder("pulsar://127.0.0.1:6650", TokioExecutor)
        .build()
        .await
        .unwrap()
}

#[cfg(test)]
pub(crate) async fn create_partitioned_topic(
    tenant: &str,
    namespace: &str,
    topic_name: &str,
    num_partitions: u32,
) {
    use reqwest::Client;

    let create_partitioned_topic_url = format!(
        "http://127.0.0.1:8080/admin/v2/persistent/{tenant}/{namespace}/{topic_name}/partitions"
    );
    let client = Client::new();
    let response = client
        .put(create_partitioned_topic_url)
        .json(&num_partitions.to_string())
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
}

/// Drops what `create` returns at each of its steps, from the first one until it finishes. Many at
/// once, so that the broker gets a creation and its close together.
#[cfg(test)]
pub(crate) async fn drop_at_each_step<F: std::future::Future>(create: impl Fn() -> F) {
    use std::task::Poll;

    use futures::{future::poll_fn, stream::FuturesUnordered, StreamExt};

    for last_step in 0.. {
        // each one is polled only when it can go on
        let creations: FuturesUnordered<_> = (0..30)
            .map(|_| {
                let mut creation = Box::pin(create());
                let mut step = 0;
                poll_fn(move |cx| {
                    let finished = creation.as_mut().poll(cx).is_ready();
                    if finished || step == last_step {
                        return Poll::Ready(finished);
                    }
                    step += 1;
                    Poll::Pending
                })
            })
            .collect();
        let finished: Vec<bool> = creations.collect().await;
        if !finished.contains(&false) {
            return;
        }
    }
}

/// Unloads a topic, which makes the broker close its producers and consumers.
#[cfg(test)]
pub(crate) async fn unload_topic(tenant: &str, namespace: &str, topic_name: &str) {
    let url = format!(
        "http://127.0.0.1:8080/admin/v2/persistent/{tenant}/{namespace}/{topic_name}/unload"
    );
    let response = reqwest::Client::new().put(url).send().await.unwrap();
    assert!(response.status().is_success());
}

/// Stats of a subscription, as the broker sees them.
#[cfg(test)]
pub(crate) async fn subscription_stats(topic_name: &str, subscription: &str) -> serde_json::Value {
    let url =
        format!("http://127.0.0.1:8080/admin/v2/persistent/public/default/{topic_name}/stats");
    let body = reqwest::get(url).await.unwrap().bytes().await.unwrap();
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    stats["subscriptions"][subscription].clone()
}

/// Compacts a topic, and waits until the broker is done.
#[cfg(test)]
pub(crate) async fn compact_topic(topic_name: &str) {
    let url =
        format!("http://127.0.0.1:8080/admin/v2/persistent/public/default/{topic_name}/compaction");
    let response = reqwest::Client::new().put(&url).send().await.unwrap();
    assert!(response.status().is_success());

    let mut last = serde_json::Value::Null;
    for _ in 0..100 {
        let body = reqwest::get(&url).await.unwrap().bytes().await.unwrap();
        last = serde_json::from_slice(&body).unwrap();
        if last["status"] == "SUCCESS" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("the compaction is not done after 10 s: {last}");
}
