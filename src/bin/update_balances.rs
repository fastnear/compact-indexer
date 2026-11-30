//! Applies the balance updates `ft-red` queues on `ft_updates`.
//!
//! Health endpoint environment (separate names from `ft-red`, which reads the same `.env`):
//!   BALANCES_HEALTH_PORT              port serving `GET /indexer-health` (default 3040, the
//!                                     same default as `ft-red`: set one of them when both run
//!                                     on one host). Returns 200 while the balances are no further
//!                                     behind the chain than the limit below, 503 otherwise
//!   BALANCES_HEALTH_MAX_LATENCY_SEC   that limit, in seconds (default 15)

mod common;
mod health;
mod redis_db;
mod rpc;

use redis_db::RedisDB;
use std::collections::HashSet;
use std::env;
use std::time::Duration;

use crate::rpc::*;
use dotenv::dotenv;
use fastnear_primitives::near_primitives::types::BlockHeight;
use serde::{Deserialize, Serialize};

const PROJECT_ID: &str = "update_balances";

#[derive(Debug, Eq, PartialEq, Hash, Clone)]
pub struct PairUpdate {
    account_id: String,
    token_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BlockUpdate {
    pub block_height: BlockHeight,
    /// Header timestamp (unix nanos) of the block. Absent in entries queued by an `ft-red` that
    /// predates the health endpoint.
    pub block_timestamp: Option<u64>,
    pub pairs: Vec<String>,
    pub accounts: Option<Vec<String>>,
}

const HEALTH_POLL_INTERVAL: Duration = Duration::from_secs(1);
const HEALTH_POLL_TIMEOUT: Duration = Duration::from_secs(3);

/// The block the balances are current up to, as `(header timestamp in unix nanos, height)`.
///
/// While updates are pending, that is the oldest one still queued. With an empty queue it is the
/// last block `ft-red` indexed, so the balances also read as stale when `ft-red` itself stops.
/// `None` means it cannot be told: a pending entry without a timestamp, or nothing indexed yet.
fn freshness_reference(
    oldest_pending: Option<&str>,
    latest_block_time: Option<&str>,
    latest_block: Option<&str>,
) -> Option<(u64, BlockHeight)> {
    match oldest_pending {
        Some(entry) => {
            let update: BlockUpdate = serde_json::from_str(entry).ok()?;
            Some((update.block_timestamp?, update.block_height))
        }
        None => Some((
            latest_block_time?.parse().ok()?,
            latest_block.and_then(|s| s.parse().ok()).unwrap_or(0),
        )),
    }
}

/// Keeps `health` pointed at `freshness_reference`.
///
/// This cannot be done from the main loop: its connection is parked in `BLMOVE` for as long as
/// the queue is empty, which is the same whether everything is applied or `ft-red` is down.
/// A poll that fails leaves the previous block in place, which then ages into unhealthy by itself.
async fn poll_freshness(redis_url: String, health: std::sync::Arc<health::StreamHealth>) {
    let client = redis::Client::open(redis_url).expect("Invalid Redis URL");
    let mut connection = None;
    let mut failing = false;
    loop {
        let poll = async {
            if connection.is_none() {
                connection = Some(client.get_multiplexed_async_connection().await?);
            }
            let reply: (Option<String>, Option<String>, Option<String>) = redis::pipe()
                .cmd("LINDEX")
                .arg("ft_updates")
                .arg(0)
                .cmd("GET")
                .arg("meta:latest_block_time")
                .cmd("GET")
                .arg("meta:latest_block")
                .query_async(connection.as_mut().unwrap())
                .await?;
            redis::RedisResult::Ok(reply)
        };
        let error = match tokio::time::timeout(HEALTH_POLL_TIMEOUT, poll).await {
            Ok(Ok((oldest_pending, latest_block_time, latest_block))) => {
                match freshness_reference(
                    oldest_pending.as_deref(),
                    latest_block_time.as_deref(),
                    latest_block.as_deref(),
                ) {
                    Some((block_timestamp, block_height)) => {
                        health.record(block_timestamp, block_height)
                    }
                    None => health.clear(),
                }
                None
            }
            Ok(Err(err)) => Some(err.to_string()),
            Err(_) => Some("timed out".to_string()),
        };
        match error {
            Some(error) => {
                connection = None;
                // Once per outage, not once per second.
                if !failing {
                    tracing::log::warn!(target: PROJECT_ID, "Health poll failed, retrying every {:?}: {}", HEALTH_POLL_INTERVAL, error);
                }
                failing = true;
            }
            None => {
                if failing {
                    tracing::log::info!(target: PROJECT_ID, "Health poll recovered");
                }
                failing = false;
            }
        }
        tokio::time::sleep(HEALTH_POLL_INTERVAL).await;
    }
}

pub struct Config {
    pub max_top_holders_count: u64,
    pub rpc_config: rpc::RpcConfig,
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    openssl_probe::init_ssl_cert_env_vars();
    dotenv().ok();

    common::setup_tracing("update_balances=info,redis=info,rpc=debug");

    tracing::log::info!(target: PROJECT_ID, "Starting Balance updater");

    let redis_url = env::var("WRITE_REDIS_URL").expect("Missing env WRITE_REDIS_URL");
    let health = health::serve_from_env(
        "balances",
        "BALANCES_HEALTH_PORT",
        "BALANCES_HEALTH_MAX_LATENCY_SEC",
        PROJECT_ID,
    );
    tokio::spawn(poll_freshness(redis_url.clone(), health));

    let mut redis_db = RedisDB::new(Some(redis_url)).await;

    let config = Config {
        max_top_holders_count: env::var("MAX_TOP_HOLDERS_COUNT")
            .unwrap_or("1000".to_string())
            .parse()
            .expect("Invalid MAX_TOP_HOLDERS_COUNT"),
        rpc_config: rpc::RpcConfig::from_env(),
    };
    assert!(config.max_top_holders_count <= i64::MAX as u64);

    let path = env::var("BACKFILL_FILE").expect("BACKFILL_FILE is not set");
    if std::path::Path::new(&path).exists() {
        let f = std::fs::File::open(path).expect("Failed to open backfill file");
        let ft_update: BlockUpdate =
            serde_json::from_reader(f).expect("Failed to read backfill file");
        update_balances(&mut redis_db, vec![ft_update], &config, true).await;
    }

    let balances_batch_size: Option<usize> = env::var("BALANCES_BATCH_SIZE")
        .ok()
        .and_then(|s| s.parse().ok());

    if let Some(batch_size) = balances_batch_size {
        if batch_size > 1 {
            tracing::info!(target: PROJECT_ID, "Backfill using batch size: {}", batch_size);
            loop {
                let response: redis::RedisResult<(Vec<String>,)> =
                    with_retries!(redis_db, |connection| async {
                        redis::pipe()
                            .cmd("LRANGE")
                            .arg("ft_updates")
                            .arg("0")
                            .arg(batch_size - 1)
                            .query_async(connection)
                            .await
                    });
                let updates: (Vec<String>,) = response.expect("Failed to get ft_updates");
                let updates: Vec<BlockUpdate> = updates
                    .0
                    .into_iter()
                    .map(|s| serde_json::from_str(&s).expect("Invalid JSON"))
                    .collect();
                let count = updates.len();
                if !updates.is_empty() {
                    update_balances(&mut redis_db, updates, &config, false).await;
                }
                if count < batch_size {
                    tracing::info!(target: PROJECT_ID, "Backfill completed");
                    break;
                }
            }
        }
    }

    loop {
        let response: redis::RedisResult<(String,)> = with_retries!(redis_db, |connection| async {
            redis::pipe()
                .cmd("BLMOVE")
                .arg("ft_updates")
                .arg("ft_updates")
                .arg("LEFT")
                .arg("LEFT")
                .arg(0)
                .query_async(connection)
                .await
        });
        let (s,) = response.expect("Failed to get ft_updates");
        let ft_updates: BlockUpdate = serde_json::from_str(&s).expect("Invalid JSON");
        update_balances(&mut redis_db, vec![ft_updates], &config, false).await;
    }
}

async fn update_balances(
    redis_db: &mut RedisDB,
    block_updates: Vec<BlockUpdate>,
    config: &Config,
    backfill: bool,
) {
    if block_updates.is_empty() {
        tracing::info!(target: PROJECT_ID, "No block updates to process");
        return;
    }
    let count = block_updates.len();
    let block_height = block_updates.last().unwrap().block_height;
    let mut pairs = vec![];
    let mut accounts = vec![];
    for block_update in block_updates {
        pairs.extend(block_update.pairs);
        if let Some(accs) = block_update.accounts {
            accounts.extend(accs);
        }
    }

    let mut tasks = vec![];
    // Pair tasks
    tasks.extend(pairs.iter().map(|pair| {
        let (token_id, account_id) = pair.split_once(':').unwrap();
        let account_id = account_id.to_string();
        RpcTask::FtPair {
            block_height: Some(block_height),
            token_id: token_id.to_string(),
            account_id: account_id.to_string(),
        }
    }));
    tasks.extend(accounts.iter().map(|account_id| RpcTask::AccountState {
        block_height: Some(block_height),
        account_id: account_id.clone(),
    }));

    let results = fetch_from_rpc(&tasks, &config.rpc_config)
        .await
        .expect("Failed to fetch updates from the RPC");

    let all_tokens: HashSet<&String> = results
        .iter()
        .filter_map(|b| match &b.task {
            RpcTask::FtPair { token_id, .. } => Some(token_id),
            _ => None,
        })
        .collect();

    let limit_arg = -(config.max_top_holders_count as i64 + 1);

    let mut real_tokens = HashSet::new();
    for RpcResultPair { task, result } in &results {
        match task {
            RpcTask::FtPair { token_id, .. } => {
                let balance = result.as_ref().map(|r| r.unwrap_as_ft_pair().balance);
                if balance.is_some() {
                    real_tokens.insert(token_id);
                }
            }
            _ => {}
        }
    }

    // Save balances to redis
    let res: redis::RedisResult<()> = with_retries!(redis_db, |connection| async {
        let mut pipe = redis::pipe();
        pipe.cmd("LPOP").arg("ft_updates").arg(count).ignore();
        for RpcResultPair { task, result } in &results {
            match task {
                RpcTask::FtPair {
                    token_id,
                    account_id,
                    ..
                } => {
                    let balance = result.as_ref().map(|r| r.unwrap_as_ft_pair().balance);
                    if balance.is_none() {
                        if real_tokens.contains(token_id) {
                            tracing::info!(target: PROJECT_ID, "No balance for token {} account {}", token_id, account_id);
                        }
                    }
                    pipe.cmd(if backfill { "HSETNX" } else { "HSET" })
                        .arg(format!("b:{}", token_id))
                        .arg(account_id)
                        .arg(balance.as_ref().map(|s| s.to_string()).unwrap_or_default())
                        .ignore();

                    if let Some(balance) = balance {
                        pipe.cmd("ZADD").arg(format!("tb:{}", token_id));
                        if backfill {
                            pipe.arg("NX");
                        }
                        pipe.arg(balance.to_string()).arg(account_id).ignore();
                    }
                }
                RpcTask::AccountState { account_id, .. } => {
                    let account_state = result.as_ref().map(|r| r.unwrap_as_account_state());
                    pipe.cmd(if backfill { "HSETNX" } else { "HSET" })
                        .arg("accounts")
                        .arg(account_id)
                        .arg(
                            account_state
                                .as_ref()
                                .map(|s| serde_json::to_string(s).unwrap())
                                .unwrap_or_default(),
                        )
                        .ignore();
                    if let Some(account_state) = account_state {
                        pipe.cmd("ZADD").arg("top_account_total");
                        if backfill {
                            pipe.arg("NX");
                        }
                        pipe.arg((account_state.balance + account_state.locked).to_string())
                            .arg(account_id)
                            .ignore();

                        pipe.cmd("ZADD").arg("top_account_liquid");
                        if backfill {
                            pipe.arg("NX");
                        }
                        pipe.arg(account_state.balance.to_string())
                            .arg(account_id)
                            .ignore();

                        pipe.cmd("ZADD").arg("top_account_staked");
                        if backfill {
                            pipe.arg("NX");
                        }
                        pipe.arg(account_state.locked.to_string())
                            .arg(account_id)
                            .ignore();

                        pipe.cmd("ZADD").arg("top_account_storage");
                        if backfill {
                            pipe.arg("NX");
                        }
                        pipe.arg(account_state.storage_bytes.to_string())
                            .arg(account_id)
                            .ignore();
                    }
                }
                _ => unreachable!(),
            };
        }

        // Keeping sorted sets lengths to a fixed size
        for token_id in &all_tokens {
            pipe.cmd("ZREMRANGEBYRANK")
                .arg(format!("tb:{}", token_id))
                .arg(0)
                .arg(limit_arg)
                .ignore();
        }

        if !accounts.is_empty() {
            pipe.cmd("ZREMRANGEBYRANK")
                .arg("top_account_total")
                .arg(0)
                .arg(limit_arg)
                .ignore();
            pipe.cmd("ZREMRANGEBYRANK")
                .arg("top_account_liquid")
                .arg(0)
                .arg(limit_arg)
                .ignore();
            pipe.cmd("ZREMRANGEBYRANK")
                .arg("top_account_staked")
                .arg(0)
                .arg(limit_arg)
                .ignore();
            pipe.cmd("ZREMRANGEBYRANK")
                .arg("top_account_storage")
                .arg(0)
                .arg(limit_arg)
                .ignore();
        }

        if !backfill {
            pipe.cmd("SET")
                .arg("meta:latest_balance_block")
                .arg(block_height)
                .ignore();
        }
        pipe.query_async(connection).await
    });
    res.expect("Failed to update");

    tracing::info!(target: PROJECT_ID, "Updated {} tasks for block {}{}", tasks.len(), block_height, if count > 1 || backfill { " (backfill)" } else { "" });

    // Delete pending update
    if backfill {
        let path = env::var("BACKFILL_FILE").expect("BACKFILL_FILE is not set");
        std::fs::remove_file(path).expect("Failed to remove backfill file");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balances_are_as_fresh_as_the_oldest_pending_update() {
        let pending = r#"{"block_height":100,"block_timestamp":5000,"pairs":[],"accounts":null}"#;
        // A pending update wins over ft-red's head: the balances are only good up to it.
        assert_eq!(
            freshness_reference(Some(pending), Some("9000"), Some("104")),
            Some((5000, 100))
        );
    }

    #[test]
    fn an_empty_queue_is_as_fresh_as_ft_red() {
        assert_eq!(
            freshness_reference(None, Some("9000"), Some("104")),
            Some((9000, 104))
        );
        // ft-red has not indexed anything yet.
        assert_eq!(freshness_reference(None, None, None), None);
        assert_eq!(
            freshness_reference(None, Some("garbage"), Some("104")),
            None
        );
    }

    #[test]
    fn a_pending_update_without_a_timestamp_is_unknown() {
        // Queued by an ft-red that predates the health endpoint. Falling back to ft-red's head
        // here would report a long backlog as fresh.
        let old = r#"{"block_height":100,"pairs":["t:a"],"accounts":["a"]}"#;
        assert_eq!(
            freshness_reference(Some(old), Some("9000"), Some("104")),
            None
        );
        assert_eq!(
            freshness_reference(Some("not json"), Some("9000"), None),
            None
        );
    }

    #[test]
    fn entries_from_an_old_ft_red_still_parse() {
        let old = r#"{"block_height":100,"pairs":["t:a"],"accounts":["a"]}"#;
        let update: BlockUpdate = serde_json::from_str(old).unwrap();
        assert_eq!(update.block_timestamp, None);
        assert_eq!(update.pairs, vec!["t:a".to_string()]);
    }
}
