//! `GET /indexer-health`: 200 while the indexer's last block is recent enough, 503 otherwise.
//!
//! The indexer records the header timestamp of each block it finishes; the endpoint compares that
//! with the clock at request time. A stalled indexer therefore reads as growing latency instead of
//! freezing at the last value it logged.

use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub const DEFAULT_PORT: u16 = 3040;
pub const DEFAULT_MAX_LATENCY_SEC: f64 = 15.0;

/// The last block a stream finished, shared with the health server thread.
#[derive(Default)]
pub struct StreamHealth {
    /// Header timestamp (unix nanos) of the last block. 0 while there is none to report.
    last_block_timestamp_ns: AtomicU64,
    last_block_height: AtomicU64,
}

#[allow(dead_code)]
impl StreamHealth {
    pub fn record(&self, block_timestamp_ns: u64, block_height: u64) {
        self.last_block_timestamp_ns
            .store(block_timestamp_ns, Ordering::Relaxed);
        self.last_block_height
            .store(block_height, Ordering::Relaxed);
    }

    /// Back to "nothing to report", which the endpoint treats as unhealthy.
    pub fn clear(&self) {
        self.record(0, 0);
    }
}

/// One stream as `/indexer-health` judges it.
pub struct HealthCheck {
    pub name: &'static str,
    pub max_latency: Duration,
    pub health: Arc<StreamHealth>,
}

/// Whether a stream's last block is recent enough. A stream with no block yet is unhealthy.
fn stream_is_healthy(now_ns: u64, last_block_timestamp_ns: u64, max_latency: Duration) -> bool {
    last_block_timestamp_ns != 0
        && Duration::from_nanos(now_ns.saturating_sub(last_block_timestamp_ns)) < max_latency
}

async fn indexer_health(checks: actix_web::web::Data<Vec<HealthCheck>>) -> actix_web::HttpResponse {
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut all_healthy = true;
    let streams: Vec<_> = checks
        .iter()
        .map(|check| {
            let timestamp_ns = check.health.last_block_timestamp_ns.load(Ordering::Relaxed);
            let block_height = check.health.last_block_height.load(Ordering::Relaxed);
            let healthy = stream_is_healthy(now_ns, timestamp_ns, check.max_latency);
            all_healthy &= healthy;
            let seen = timestamp_ns != 0;
            serde_json::json!({
                "name": check.name,
                "healthy": healthy,
                "block_height": seen.then_some(block_height),
                "latency_sec": seen.then(|| now_ns.saturating_sub(timestamp_ns) as f64 / 1e9f64),
                "max_latency_sec": check.max_latency.as_secs_f64(),
            })
        })
        .collect();
    let body = serde_json::json!({ "healthy": all_healthy, "streams": streams });
    if all_healthy {
        actix_web::HttpResponse::Ok().json(body)
    } else {
        actix_web::HttpResponse::ServiceUnavailable().json(body)
    }
}

/// Serves `/indexer-health` on `listener` from a dedicated thread.
///
/// The server gets its own actix system rather than a task on the indexer's tokio runtime. Block
/// parsing runs synchronously on that runtime's workers, and a health endpoint that shares them
/// stops answering exactly when the indexer is busy or stuck - which is when it has to say 503.
pub fn serve(listener: TcpListener, checks: Vec<HealthCheck>, log_target: &'static str) {
    listener
        .set_nonblocking(true)
        .expect("Failed to make the indexer health listener non-blocking");
    let checks = actix_web::web::Data::new(checks);
    std::thread::Builder::new()
        .name("indexer-health".to_string())
        .spawn(move || {
            let result = actix_rt::System::new().block_on(async move {
                actix_web::HttpServer::new(move || {
                    actix_web::App::new()
                        .app_data(checks.clone())
                        .route("/indexer-health", actix_web::web::get().to(indexer_health))
                        // Some uptime checkers probe with HEAD; without this they would get a 404.
                        .route("/indexer-health", actix_web::web::head().to(indexer_health))
                })
                .workers(1)
                // The indexers handle SIGTERM/SIGINT themselves. Left enabled, actix-web would
                // take the signals over and shut down only this server.
                .disable_signals()
                .listen(listener)?
                .run()
                .await
            });
            if let Err(err) = result {
                tracing::log::error!(target: log_target, "Indexer health server stopped: {}", err);
            }
        })
        .expect("Failed to spawn the indexer health thread");
}

/// Starts the endpoint for a single stream, configured by the two given env vars, and returns the
/// handle the indexer records its progress into.
///
/// Panics if the port is taken: quietly running without the endpoint would let a probe read
/// whichever other indexer does own that port.
pub fn serve_from_env(
    name: &'static str,
    port_var: &str,
    max_latency_var: &str,
    log_target: &'static str,
) -> Arc<StreamHealth> {
    let port: u16 = std::env::var(port_var)
        .map(|s| {
            s.parse()
                .unwrap_or_else(|_| panic!("Failed to parse {}", port_var))
        })
        .unwrap_or(DEFAULT_PORT);
    let max_latency_sec: f64 = std::env::var(max_latency_var)
        .map(|s| {
            s.parse()
                .unwrap_or_else(|_| panic!("Failed to parse {}", max_latency_var))
        })
        .unwrap_or(DEFAULT_MAX_LATENCY_SEC);
    let max_latency = Duration::try_from_secs_f64(max_latency_sec)
        .unwrap_or_else(|_| panic!("{} must be a non-negative number", max_latency_var));

    let listener = TcpListener::bind(("0.0.0.0", port)).unwrap_or_else(|err| {
        panic!(
            "Failed to bind indexer health to port {} (set {} to change it): {}",
            port, port_var, err
        )
    });
    let health = Arc::new(StreamHealth::default());
    serve(
        listener,
        vec![HealthCheck {
            name,
            max_latency,
            health: Arc::clone(&health),
        }],
        log_target,
    );
    tracing::log::info!(target: log_target, "Serving indexer health on 0.0.0.0:{}/indexer-health (max latency {} sec)", port, max_latency_sec);
    health
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    const SEC: u64 = 1_000_000_000;

    fn now_ns() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    /// Returns the status code and the body.
    fn probe(port: u16, method: &str) -> (u16, String) {
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write!(
            stream,
            "{} /indexer-health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
            method
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let status = response.split(' ').nth(1).unwrap().parse().unwrap();
        let body = response
            .split_once("\r\n\r\n")
            .map(|(_, body)| body.to_string())
            .unwrap_or_default();
        (status, body)
    }

    #[test]
    fn stream_health_follows_the_age_of_the_last_block() {
        let now = 1_000 * SEC;
        let limit = Duration::from_secs(5);

        // No block yet.
        assert!(!stream_is_healthy(now, 0, limit));

        assert!(stream_is_healthy(now, now - SEC, limit));
        assert!(stream_is_healthy(now, now - 5 * SEC + 1, limit));
        // The limit itself is already too old: healthy means strictly below it.
        assert!(!stream_is_healthy(now, now - 5 * SEC, limit));
        assert!(!stream_is_healthy(now, now - 60 * SEC, limit));

        // A block stamped ahead of the local clock reads as zero latency.
        assert!(stream_is_healthy(now, now + SEC, limit));
    }

    /// Deliberately not a tokio test: the endpoint must answer with no runtime of the indexer's
    /// to lean on, since it has to keep answering while that runtime is busy.
    #[test]
    fn endpoint_turns_503_when_the_stream_is_stale() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let health = Arc::new(StreamHealth::default());
        serve(
            listener,
            vec![HealthCheck {
                name: "final",
                max_latency: Duration::from_secs(5),
                health: Arc::clone(&health),
            }],
            "test",
        );

        // No block yet.
        let (status, body) = probe(port, "GET");
        assert_eq!(status, 503);
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["healthy"], false);
        assert!(body["streams"][0]["block_height"].is_null());

        health.record(now_ns(), 42);
        let (status, body) = probe(port, "GET");
        assert_eq!(status, 200);
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["healthy"], true);
        assert_eq!(body["streams"][0]["name"], "final");
        assert_eq!(body["streams"][0]["block_height"], 42);
        assert_eq!(probe(port, "HEAD").0, 200);

        // The indexer stops making progress: the same block just gets older.
        health.record(now_ns() - 10 * SEC, 42);
        let (status, body) = probe(port, "GET");
        assert_eq!(status, 503);
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["streams"][0]["healthy"], false);

        health.record(now_ns(), 43);
        assert_eq!(probe(port, "GET").0, 200);
        health.clear();
        assert_eq!(probe(port, "GET").0, 503);
    }
}
