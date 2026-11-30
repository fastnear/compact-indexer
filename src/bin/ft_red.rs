//! Indexes fungible-token, NFT, staking and access-key changes into Redis, and queues the touched
//! balances on `ft_updates` for `update-balances`.
//!
//! Health endpoint environment:
//!   INDEXER_HEALTH_PORT               port serving `GET /indexer-health` (default 3040). Returns
//!                                     200 while the last block written to Redis is younger than
//!                                     the limit below, 503 otherwise
//!   INDEXER_HEALTH_MAX_LATENCY_SEC    that limit, in seconds (default 15)

mod click;
mod common;
mod health;
mod redis_db;

use crate::click::{extract_rows, ActionKind, ActionRow, EventRow, ReceiptStatus};
use dotenv::dotenv;
use fastnear_neardata_fetcher::fetcher;
use fastnear_primitives::block_with_tx_hash::BlockWithTxHashes;
use fastnear_primitives::near_primitives::views::StateChangeValueView;
use fastnear_primitives::near_primitives::account::id::AccountType;
use fastnear_primitives::near_primitives::types::{AccountId, BlockHeight};
use fastnear_primitives::types::ChainId;
use near_crypto::{PublicKey, PublicKeyHandle};
use redis_db::RedisDB;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::env;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

const PROJECT_ID: &str = "ft_red";

#[derive(Debug, Eq, PartialEq, Hash, Clone)]
pub struct PairUpdate {
    account_id: String,
    token_id: String,
}

#[derive(Debug, Eq, PartialEq, Hash)]
pub struct PublicKeyPair {
    account_id: String,
    public_key: PublicKeyHandle,
}

#[derive(Debug, Copy, Clone)]
pub enum PublicKeyUpdateType {
    AddedFullAccess,
    AddedLimitedAccessKey,
    AddedGasKeyFullAccess,
    AddedGasKeyLimitedAccessKey,
    RemovedKey,
}

impl PublicKeyUpdateType {
    /// Value stored under the account's field of `pk:<key>`. The API treats `f` and
    /// `gf` as full access; `/all` returns every field regardless of flag.
    fn redis_flag(self) -> Option<&'static str> {
        match self {
            Self::AddedFullAccess => Some("f"),
            Self::AddedLimitedAccessKey => Some("l"),
            Self::AddedGasKeyFullAccess => Some("gf"),
            Self::AddedGasKeyLimitedAccessKey => Some("gl"),
            Self::RemovedKey => None,
        }
    }
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    openssl_probe::init_ssl_cert_env_vars();
    dotenv().ok();

    let is_running = Arc::new(AtomicBool::new(true));
    let ctrl_c_running = is_running.clone();
    let mut signals = signal_hook::iterator::Signals::new(&[
        signal_hook::consts::SIGTERM,
        signal_hook::consts::SIGINT,
    ])
    .unwrap();
    // `signals.forever()` is blocking, so it needs a dedicated OS thread. Running it on a tokio
    // worker blocks the runtime shutdown forever, e.g. the process hangs after a panic.
    std::thread::spawn(move || {
        for sig in signals.forever() {
            match sig {
                signal_hook::consts::SIGTERM | signal_hook::consts::SIGINT => {
                    println!("Received signal {}, shutting down...", sig);
                    ctrl_c_running.store(false, Ordering::SeqCst);
                    break;
                }
                _ => unreachable!(),
            }
        }
    });

    common::setup_tracing("ft_red=info,redis=info,clickhouse=info,neardata-fetcher=info");

    tracing::log::info!(target: PROJECT_ID, "Starting FT Redis Indexer");

    // Bound before anything that can block on Redis or neardata, so a start-up that hangs there
    // reports 503 rather than refusing connections.
    let health = health::serve_from_env(
        "final",
        "INDEXER_HEALTH_PORT",
        "INDEXER_HEALTH_MAX_LATENCY_SEC",
        PROJECT_ID,
    );

    let mut write_redis_db = RedisDB::new(Some(
        env::var("WRITE_REDIS_URL").expect("Missing env WRITE_REDIS_URL"),
    ))
    .await;

    let client = reqwest::Client::new();
    let chain_id = ChainId::try_from(std::env::var("CHAIN_ID").expect("CHAIN_ID is not set"))
        .expect("Invalid chain id");
    let first_block_height = fetcher::fetch_first_block(&client, chain_id)
        .await
        .expect("First block doesn't exists")
        .block
        .header
        .height;
    tracing::log::info!(target: PROJECT_ID, "First redis block {}", first_block_height);
    let auth_bearer_token = std::env::var("AUTH_BEARER_TOKEN").ok();

    let last_block_height: redis::RedisResult<Option<String>> =
        with_retries!(write_redis_db, |connection| async {
            redis::cmd("GET")
                .arg("meta:latest_block")
                .query_async(connection)
                .await
        });
    let last_block_height: Option<BlockHeight> = last_block_height
        .expect("Failed to get the latest block")
        .map(|s| s.parse().expect("Failed to parse the latest block"));

    let start_block_height = last_block_height.map(|b| b + 1).unwrap_or_else(|| {
        std::env::var("START_BLOCK")
            .map(|s| s.parse().expect("Failed to parse START_BLOCK"))
            .expect("START_BLOCK is not set")
    });
    tracing::log::info!(target: PROJECT_ID, "Resuming from {}", start_block_height);

    let num_threads = std::env::var("NUM_THREADS")
        .map(|s| s.parse::<u64>().expect("Failed to parse NUM_THREADS"))
        .unwrap_or(4);
    let num_lookahead_threads = std::env::var("NUM_LOOKAHEAD_THREADS")
        .map(|s| {
            s.parse::<u64>()
                .expect("Failed to parse NUM_LOOKAHEAD_THREADS")
        })
        .unwrap_or(4);

    let (sender, receiver) = mpsc::channel(100);
    let mut builder = fetcher::FetcherConfigBuilder::new()
        .chain_id(chain_id)
        .num_threads(num_threads)
        .start_block_height(start_block_height);
    if let Some(auth_bearer_token) = auth_bearer_token {
        builder = builder.auth_bearer_token(auth_bearer_token);
    }
    let mut config = builder.build();
    // Temporary fix, since FetcherConfigBuilder doesn't support num_lookahead_threads
    config.num_lookahead_threads = num_lookahead_threads;
    tokio::spawn(fetcher::start_fetcher(config, sender, is_running.clone()));

    listen_blocks(receiver, write_redis_db, chain_id, &health).await;

    // The fetcher only stops on its own when it fails. Exit with an error so it gets restarted.
    if is_running.load(Ordering::SeqCst) {
        panic!("Block stream ended unexpectedly");
    }
}

async fn listen_blocks(
    mut stream: mpsc::Receiver<BlockWithTxHashes>,
    mut redis_db: RedisDB,
    chain_id: ChainId,
    health: &health::StreamHealth,
) {
    while let Some(streamer_message) = stream.recv().await {
        let block_height = streamer_message.block.header.height;
        let block_timestamp = streamer_message.block.header.timestamp_nanosec;
        let current_time_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        let time_diff_ns = current_time_ns.saturating_sub(block_timestamp);
        tracing::log::info!(target: PROJECT_ID, "Processing block {}\tlatency {:.3} sec", block_height, time_diff_ns as f64 / 1e9f64);
        let key_deletions = extract_key_deletions(&streamer_message);
        let (actions, events) = extract_rows(streamer_message);

        let mut to_update: HashMap<String, Vec<(String, String)>> = HashMap::new();

        let ft_pairs = extract_ft_pairs(&actions, &events, chain_id);
        let accounts = extract_all_accounts(&actions, chain_id);

        add_pairs_to_update("ft", ft_pairs.clone(), &mut to_update, block_height);
        add_pairs_to_update(
            "nf",
            extract_nft_pairs(&actions, &events, chain_id),
            &mut to_update,
            block_height,
        );
        add_pairs_to_update(
            "st",
            extract_staking_pairs(&actions, chain_id),
            &mut to_update,
            block_height,
        );
        let mut public_key_updates = extract_public_keys(&actions, chain_id);
        // A DeleteAccount drops every key on the account without a DeleteKey action
        // ever appearing, so the actions alone leave those entries behind forever.
        // The runtime's own state changes record each removal; apply them last so
        // they win over whatever the actions said about the same key.
        for pair in key_deletions {
            public_key_updates.insert(pair, PublicKeyUpdateType::RemovedKey);
        }

        tracing::log::info!(target: PROJECT_ID, "Updating {} accounts, {} keys", to_update.len(), public_key_updates.len());
        // tracing::log::info!(target: PROJECT_ID, "Updating keys {:?}", public_key_updates);
        // tracing::log::info!(target: PROJECT_ID, "Updating accounts {:?}", to_update);

        let res: redis::RedisResult<()> = with_retries!(redis_db, |connection| async {
            let mut pipe = redis::pipe();
            for (key, fields_data) in &to_update {
                pipe.cmd("HSET").arg(key).arg(fields_data).ignore();
            }
            for (pair, update_type) in &public_key_updates {
                let key = format!("pk:{}", pair.public_key);
                match update_type.redis_flag() {
                    Some(flag) => {
                        pipe.cmd("HSET")
                            .arg(key)
                            .arg(&pair.account_id)
                            .arg(flag)
                            .ignore();
                    }
                    None => {
                        pipe.cmd("HDEL").arg(key).arg(&pair.account_id).ignore();
                    }
                }
            }

            pipe.cmd("SET")
                .arg("meta:latest_block")
                .arg(block_height)
                .ignore();

            pipe.cmd("SET")
                .arg("meta:latest_block_time")
                .arg(block_timestamp.to_string())
                .ignore();

            if !ft_pairs.is_empty() || !accounts.is_empty() {
                pipe.cmd("RPUSH")
                    .arg("ft_updates")
                    .arg(json!({
                        "block_height": block_height,
                        // Lets `update-balances` report how old its oldest pending update is.
                        "block_timestamp": block_timestamp,
                        "pairs": ft_pairs.iter().map(|pair| format!("{}:{}", pair.token_id, pair.account_id)).collect::<Vec<_>>(),
                        "accounts": &accounts
                    }).to_string())
                    .ignore();
            }

            pipe.query_async(connection).await
        });
        res.expect("Failed to update");
        health.record(block_timestamp, block_height);
    }
}

fn extract_staking_pairs(actions: &[ActionRow], _chain_id: ChainId) -> HashSet<PairUpdate> {
    // Extract matching (account_id, validator_id) for staking changes
    let mut pairs = HashSet::new();
    for action in actions {
        if action.status != ReceiptStatus::Success || action.action != ActionKind::FunctionCall {
            continue;
        }
        if action.account_id.ends_with(".poolv1.near")
            || action.account_id.ends_with(".pool.near")
            || action.account_id.ends_with(".pool.f863973.m0")
        {
            pairs.insert(PairUpdate {
                account_id: action.predecessor_id.clone(),
                token_id: action.account_id.clone(),
            });
        }
    }

    pairs
}

/// Keys the block's state changes leave deleted: an `access_key_deletion` with no
/// later `access_key_update` for the same account and key in the same block.
/// Order within the block matters -- a key deleted and re-added in one block ends
/// up present, and must not be removed.
fn extract_key_deletions(msg: &BlockWithTxHashes) -> Vec<PublicKeyPair> {
    let mut deleted: HashMap<PublicKeyPair, bool> = HashMap::new();
    for shard in &msg.shards {
        for change in &shard.state_changes {
            let (account_id, public_key, is_deletion) = match &change.value {
                StateChangeValueView::AccessKeyDeletion {
                    account_id,
                    public_key,
                } => (account_id, public_key, true),
                StateChangeValueView::AccessKeyUpdate {
                    account_id,
                    public_key,
                    ..
                } => (account_id, public_key, false),
                _ => continue,
            };
            deleted.insert(
                PublicKeyPair {
                    account_id: account_id.to_string(),
                    public_key: public_key.clone(),
                },
                is_deletion,
            );
        }
    }
    deleted
        .into_iter()
        .filter_map(|(pair, is_deletion)| is_deletion.then_some(pair))
        .collect()
}

fn extract_public_keys(
    actions: &[ActionRow],
    _chain_id: ChainId,
) -> HashMap<PublicKeyPair, PublicKeyUpdateType> {
    // Extract matching (account_id, validator_id) for staking changes
    let mut pairs = HashMap::new();
    for action in actions {
        if action.status != ReceiptStatus::Success {
            continue;
        }
        match action.action {
            ActionKind::AddKey | ActionKind::DeleteKey => {
                let public_key: PublicKeyHandle = PublicKey::from_str(
                    &action
                        .public_key
                        .as_ref()
                        .expect("Missing PublicKey for AddKey action"),
                )
                .expect("Invalid public key")
                .into();
                if action.action == ActionKind::AddKey {
                    pairs.insert(
                        PublicKeyPair {
                            account_id: action.account_id.clone(),
                            public_key,
                        },
                        // A gas key is created as one by the AddKey itself; the two
                        // gas-key actions only move balance, so this never changes later.
                        match (action.is_gas_key, action.access_key_contract_id.is_none()) {
                            (false, true) => PublicKeyUpdateType::AddedFullAccess,
                            (false, false) => PublicKeyUpdateType::AddedLimitedAccessKey,
                            (true, true) => PublicKeyUpdateType::AddedGasKeyFullAccess,
                            (true, false) => PublicKeyUpdateType::AddedGasKeyLimitedAccessKey,
                        },
                    );
                } else {
                    pairs.insert(
                        PublicKeyPair {
                            account_id: action.account_id.clone(),
                            public_key,
                        },
                        PublicKeyUpdateType::RemovedKey,
                    );
                }
            }
            ActionKind::Transfer => {
                if action.predecessor_id == "system" {
                    continue;
                }
                let account_id =
                    AccountId::from_str(&action.account_id).expect("Invalid account_id");
                if account_id.get_account_type() == AccountType::NearImplicitAccount {
                    let bytes = hex::decode(&account_id.as_str()).expect("Invalid hex");
                    let public_key: PublicKeyHandle =
                        PublicKey::ED25519(bytes.as_slice().try_into().unwrap()).into();
                    pairs.insert(
                        PublicKeyPair {
                            account_id: account_id.to_string(),
                            public_key,
                        },
                        PublicKeyUpdateType::AddedFullAccess,
                    );
                }
            }
            _ => {}
        }
    }

    pairs
}

fn extract_ft_pairs(
    actions: &[ActionRow],
    events: &[EventRow],
    _chain_id: ChainId,
) -> HashSet<PairUpdate> {
    // Extract matching (account_id, token_id) for FT changes
    let mut pairs = HashSet::new();
    for action in actions {
        if action.status != ReceiptStatus::Success {
            continue;
        }
        let token_id = &action.account_id;
        if token_id.ends_with(".poolv1.near")
            || token_id.ends_with(".pool.near")
            || token_id.ends_with(".lockup.near")
            || token_id.ends_with(".pool.f863973.m0")
        {
            continue;
        }
        if action.method_name.is_none() {
            continue;
        }
        let method_name = action.method_name.as_ref().unwrap();
        // Special case for HERE staking contract
        if token_id == "storage.herewallet.near" {
            if ["deposit", "withdraw"].contains(&method_name.as_str()) {
                pairs.insert(PairUpdate {
                    account_id: action.predecessor_id.clone(),
                    token_id: token_id.clone(),
                });
            }
        }
        if token_id.ends_with(".factory.bridge.near")
            || token_id == "aurora"
            || token_id.ends_with(".factory.sepolia.testnet")
            || token_id.ends_with(".factory.goerli.testnet")
        {
            if ["mint", "burn"].contains(&method_name.as_str()) {
                if let Some(account_id) = action.args_account_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            }
            if method_name == "withdraw" {
                pairs.insert(PairUpdate {
                    account_id: action.predecessor_id.clone(),
                    token_id: token_id.clone(),
                });
            }
        }
        if [
            "ft_transfer_call",
            "ft_transfer",
            "ft_mint",
            "ft_burn",
            "near_withdraw",
            "near_deposit",
            "deposit_and_stake",
        ]
        .contains(&method_name.as_str())
        {
            pairs.insert(PairUpdate {
                account_id: action.predecessor_id.clone(),
                token_id: token_id.clone(),
            });
            if let Some(account_id) = action.args_receiver_id.as_ref() {
                pairs.insert(PairUpdate {
                    account_id: account_id.clone(),
                    token_id: token_id.clone(),
                });
            }
        }
        if method_name == "ft_resolve_transfer" {
            if let Some(account_id) = action.args_sender_id.as_ref() {
                pairs.insert(PairUpdate {
                    account_id: account_id.clone(),
                    token_id: token_id.clone(),
                });
            }
            if let Some(account_id) = action.args_receiver_id.as_ref() {
                pairs.insert(PairUpdate {
                    account_id: account_id.clone(),
                    token_id: token_id.clone(),
                });
            }
        }
    }
    for event in events {
        if event.status != ReceiptStatus::Success {
            continue;
        }
        let token_id = &event.account_id;
        if let Some(event_type) = event.event.as_ref() {
            if ["ft_mint", "ft_burn"].contains(&event_type.as_str()) {
                if let Some(account_id) = event.data_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            } else if event_type == "ft_transfer" {
                if let Some(account_id) = event.data_new_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
                if let Some(account_id) = event.data_old_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            }
        }
    }

    pairs
}

fn extract_nft_pairs(
    actions: &[ActionRow],
    events: &[EventRow],
    _chain_id: ChainId,
) -> HashSet<PairUpdate> {
    // Extract matching (account_id, token_id) for FT changes
    let mut pairs = HashSet::new();
    for action in actions {
        if action.status != ReceiptStatus::Success {
            continue;
        }
        let token_id = &action.account_id;
        if let Some(method_name) = action.method_name.as_ref() {
            if [
                "nft_transfer_call",
                "nft_transfer",
                "nft_approve",
                "nft_revoke",
                "nft_revoke_all",
                "nft_mint",
                "nft_burn",
            ]
            .contains(&method_name.as_str())
            {
                pairs.insert(PairUpdate {
                    account_id: action.predecessor_id.clone(),
                    token_id: token_id.clone(),
                });
                if let Some(account_id) = action.args_receiver_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            }
        }
    }
    for event in events {
        if event.status != ReceiptStatus::Success {
            continue;
        }
        let token_id = &event.account_id;
        if let Some(event_type) = event.event.as_ref() {
            if ["nft_mint", "nft_burn"].contains(&event_type.as_str()) {
                if let Some(account_id) = event.data_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            } else if event_type == "nft_transfer" {
                if let Some(account_id) = event.data_new_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
                if let Some(account_id) = event.data_old_owner_id.as_ref() {
                    pairs.insert(PairUpdate {
                        account_id: account_id.clone(),
                        token_id: token_id.clone(),
                    });
                }
            }
        }
    }

    pairs
}

fn add_pairs_to_update(
    prefix: &str,
    pairs: HashSet<PairUpdate>,
    to_update: &mut HashMap<String, Vec<(String, String)>>,
    block_height: BlockHeight,
) {
    for PairUpdate {
        account_id,
        token_id,
    } in pairs
    {
        to_update
            .entry(format!("{}:{}", prefix, account_id))
            .or_insert_with(Vec::new)
            .push((token_id, block_height.to_string()));
    }
}

fn extract_all_accounts(actions: &[ActionRow], _chain_id: ChainId) -> HashSet<String> {
    actions
        .iter()
        .filter_map(|action| {
            if action.status == ReceiptStatus::Success {
                Some(action.account_id.clone())
            } else {
                None
            }
        })
        .collect()
}
