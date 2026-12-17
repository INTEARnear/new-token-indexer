use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::LazyLock,
};

use async_trait::async_trait;
use inindexer::{
    near_indexer_primitives::{
        types::{AccountId, BlockHeight},
        CryptoHash,
    },
    near_utils::FtBalance,
    neardata::NeardataProvider,
    run_indexer, BlockRange, IndexerOptions, MessageStreamer, StreamerMessage,
};
use near_min_api::RpcClient;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex, RwLock},
    task::JoinHandle,
};

use crate::new_nep141::FtMetadata;
use crate::new_nep171::HandledNep171TokensStorage;
use crate::{ContractEventHandler, EventContext, HandledNep141TokensStorage, NewTokenIndexer};

/// The trees also read the blocks just before the range, which have the transactions of the
/// receipts at its start.
const WARM_UP_BLOCKS: BlockHeight = 50;

const RECORD_ENV_VAR: &str = "RECORD_FIXTURES";

/// Streams mainnet blocks saved in `fixtures/blocks`, so that tests work offline and don't break
/// when block providers stop serving old blocks. Run tests with `RECORD_FIXTURES=1` to download
/// the missing ones from neardata.
pub struct FixtureBlocks;

#[async_trait]
impl MessageStreamer for FixtureBlocks {
    type Error = std::convert::Infallible;

    async fn stream(
        self,
        first_block_inclusive: BlockHeight,
        last_block_exclusive: Option<BlockHeight>,
    ) -> Result<
        (
            JoinHandle<Result<(), Self::Error>>,
            mpsc::Receiver<StreamerMessage>,
        ),
        Self::Error,
    > {
        let last_block_exclusive =
            last_block_exclusive.expect("Block fixtures need a range with an end");
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "fixtures/blocks/{first_block_inclusive}-{last_block_exclusive}.json.zst"
        ));
        let blocks: Vec<StreamerMessage> = if path.exists() {
            let compressed = std::fs::read(&path).unwrap();
            serde_json::from_slice(&zstd::decode_all(compressed.as_slice()).unwrap()).unwrap()
        } else if std::env::var_os(RECORD_ENV_VAR).is_some() {
            let mut blocks =
                download_from_neardata(first_block_inclusive, last_block_exclusive).await;
            strip_unused_warm_up_data(&mut blocks, first_block_inclusive + WARM_UP_BLOCKS);
            let json = serde_json::to_vec(&blocks).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, zstd::encode_all(json.as_slice(), 19).unwrap()).unwrap();
            blocks
        } else {
            panic!(
                "No block fixture {}, run the test with {RECORD_ENV_VAR}=1 to download it",
                path.display()
            );
        };

        let (sender, receiver) = mpsc::channel(blocks.len());
        for block in blocks {
            sender.try_send(block).unwrap();
        }
        Ok((tokio::spawn(async { Ok(()) }), receiver))
    }
}

async fn download_from_neardata(
    first_block_inclusive: BlockHeight,
    last_block_exclusive: BlockHeight,
) -> Vec<StreamerMessage> {
    let (handle, mut receiver) = NeardataProvider::mainnet()
        .stream(first_block_inclusive, Some(last_block_exclusive))
        .await
        .unwrap();
    let mut blocks = Vec::new();
    while let Some(block) = receiver.recv().await {
        blocks.push(block);
    }
    handle.await.unwrap().unwrap();
    blocks
}

/// Warm-up blocks only fill the transaction trees, so they only need the transactions and
/// receipts of the trees that the tested blocks use. The rest is most of the fixture size.
fn strip_unused_warm_up_data(blocks: &mut [StreamerMessage], first_tested_block: BlockHeight) {
    let first_tested_block_index =
        blocks.partition_point(|block| block.block.header.height < first_tested_block);
    let (warm_up_blocks, tested_blocks) = blocks.split_at_mut(first_tested_block_index);
    let used_transactions: HashSet<CryptoHash> = tested_blocks
        .iter()
        .flat_map(|block| &block.shards)
        .flat_map(|shard| &shard.receipt_execution_outcomes)
        .map(|receipt| receipt.tx_hash)
        .collect();
    for shard in warm_up_blocks
        .iter_mut()
        .flat_map(|block| &mut block.shards)
    {
        shard
            .receipt_execution_outcomes
            .retain(|receipt| used_transactions.contains(&receipt.tx_hash));
        shard.state_changes.clear();
        if let Some(chunk) = &mut shard.chunk {
            chunk.transactions.retain(|transaction| {
                used_transactions.contains(&transaction.outcome.execution_outcome.id)
            });
            chunk.receipts.clear();
            chunk.local_receipts.clear();
            chunk.instant_receipts.clear();
        }
    }
}

/// Where the RPC answers the tests need are recorded from. It has to keep the blocks they ask about
const RECORD_RPC_URL: &str = "https://archival-rpc.mainnet.fastnear.com";

/// The tests' RPC answers, by their method and params, as `fixtures/rpc.json` keeps them
static RPC_FIXTURES: LazyLock<std::sync::Mutex<BTreeMap<String, serde_json::Value>>> =
    LazyLock::new(|| {
        std::sync::Mutex::new(match std::fs::read(rpc_fixtures_path()) {
            Ok(json) => serde_json::from_slice(&json).unwrap(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => panic!("Failed to read the RPC fixtures: {err}"),
        })
    });

fn rpc_fixtures_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/rpc.json")
}

/// A client of a local RPC that answers from [`RPC_FIXTURES`], so that tests work offline and
/// don't change as the chain does. Run the tests with `RECORD_FIXTURES=1` to record the answers it
/// doesn't have from [`RECORD_RPC_URL`]. It doesn't retry, so a call without an answer fails at once
async fn fixture_rpc() -> RpcClient {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(answer_rpc_request(socket));
        }
    });
    RpcClient::new([url]).with_max_retries(0)
}

async fn answer_rpc_request(mut socket: TcpStream) {
    let request: serde_json::Value =
        serde_json::from_slice(&read_http_body(&mut socket).await).unwrap();
    let key = serde_json::json!([request["method"], request["params"]]).to_string();
    let recorded = RPC_FIXTURES.lock().unwrap().get(&key).cloned();
    let response = match recorded {
        Some(response) => response,
        None if std::env::var_os(RECORD_ENV_VAR).is_some() => {
            let response: serde_json::Value = reqwest::Client::new()
                .post(RECORD_RPC_URL)
                .json(&request)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .unwrap_or_else(|err| panic!("Failed to record the RPC answer to {key}: {err}"))
                .json()
                .await
                .unwrap();
            let mut fixtures = RPC_FIXTURES.lock().unwrap();
            fixtures.insert(key, response.clone());
            std::fs::write(
                rpc_fixtures_path(),
                serde_json::to_vec_pretty(&*fixtures).unwrap(),
            )
            .unwrap();
            response
        }
        None => {
            panic!("No RPC fixture for {key}, run the test with {RECORD_ENV_VAR}=1 to record it")
        }
    };
    let body = response.to_string();
    let reply = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(reply.as_bytes()).await.unwrap();
}

async fn read_http_body(socket: &mut TcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let read = socket.read(&mut chunk).await.unwrap();
        assert!(read > 0, "The RPC request ended before its body");
        request.extend_from_slice(&chunk[..read]);
        let Some(head_end) = request.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&request[..head_end]).to_lowercase();
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .expect("RPC requests have a content length")
            .trim()
            .parse()
            .unwrap();
        let body = &request[head_end + 4..];
        if body.len() >= length {
            return body[..length].to_vec();
        }
    }
}

#[derive(Default)]
struct TestHandler {
    nep141_events: Mutex<HashMap<AccountId, Vec<EventContext>>>,
    nep171_events: Mutex<HashMap<AccountId, Vec<EventContext>>>,
}

#[async_trait]
impl ContractEventHandler for TestHandler {
    async fn handle_new_nep141(
        &self,
        account_id: AccountId,
        _metadata: FtMetadata,
        _total_supply: FtBalance,
        context: EventContext,
    ) {
        self.nep141_events
            .lock()
            .await
            .entry(account_id)
            .or_default()
            .push(context);
    }

    async fn handle_new_nep171(&self, account_id: AccountId, context: EventContext) {
        self.nep171_events
            .lock()
            .await
            .entry(account_id)
            .or_default()
            .push(context);
    }

    async fn flush_events(&self, _block_height: BlockHeight) {}
}

#[derive(Default)]
struct TestStorage {
    handled_accounts: RwLock<HashSet<AccountId>>,
}

#[async_trait]
impl HandledNep141TokensStorage for TestStorage {
    async fn is_already_indexed(&self, account_id: &AccountId) -> bool {
        self.handled_accounts.read().await.contains(account_id)
    }

    async fn mark_handled(&self, account_id: AccountId) {
        self.handled_accounts.write().await.insert(account_id);
    }
}

#[async_trait]
impl HandledNep171TokensStorage for TestStorage {
    async fn is_already_indexed(&self, account_id: &AccountId) -> bool {
        self.handled_accounts.read().await.contains(account_id)
    }

    async fn mark_handled(&self, account_id: AccountId) {
        self.handled_accounts.write().await.insert(account_id);
    }
}

#[tokio::test]
async fn detects_tkn_factory() {
    let handler = TestHandler::default();

    let mut indexer = NewTokenIndexer::new(
        handler,
        fixture_rpc().await,
        TestStorage::default(),
        TestStorage::default(),
    );

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 114_625_047,
                end_exclusive: Some(114_625_060),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .nep141_events
            .lock()
            .await
            .get(&"intel.tkn.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (EventContext {
                transaction_id: "9SUSdf3rMfQi96znJ5DbjyMqhLud9G9bhVyMvogFaoNK"
                    .parse()
                    .unwrap(),
                receipt_id: "7MiLFpVunJQKKjzY6o2b58GDqyi1wG3W8f51QFBa83fm"
                    .parse()
                    .unwrap(),
                block_height: 114625057,
                block_timestamp_nanosec: 1710328781107609847,
            })
        ]
    );
}

#[tokio::test]
async fn detects_custom_token_contracts() {
    let handler = TestHandler::default();

    let mut indexer = NewTokenIndexer::new(
        handler,
        fixture_rpc().await,
        TestStorage::default(),
        TestStorage::default(),
    );

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124_593_976,
                end_exclusive: Some(124_593_980),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .nep141_events
            .lock()
            .await
            .get(&"angry.tfactory.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (EventContext {
                transaction_id: "AakvpHzUZkeHtXZuWV9La6Y3FTwPmDrjqUjyJfTWVyHD"
                    .parse()
                    .unwrap(),
                receipt_id: "EGv4bscgetNtNEi25eRHG5fFykAa4ZCS8AMVZK8iNz4K"
                    .parse()
                    .unwrap(),
                block_height: 124593978,
                block_timestamp_nanosec: 1722328121254503873,
            })
        ]
    );
}

#[tokio::test]
async fn does_not_detect_non_ft_contrats() {
    let handler = TestHandler::default();

    let mut indexer = NewTokenIndexer::new(
        handler,
        fixture_rpc().await,
        TestStorage::default(),
        TestStorage::default(),
    );

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 116_538_111,
                end_exclusive: Some(116_538_113),
            })
        },
    )
    .await
    .unwrap();

    // The blocks deploy an NFT contract. Tokens that log transfers in them are detected too
    assert!(!indexer
        .handler
        .nep141_events
        .lock()
        .await
        .contains_key(&"nft.axisorder.near".parse::<AccountId>().unwrap()));
}

#[tokio::test]
async fn detects_by_events() {
    let handler = TestHandler {
        ..Default::default()
    };

    let mut indexer = NewTokenIndexer::new(
        handler,
        fixture_rpc().await,
        TestStorage::default(),
        TestStorage::default(),
    );

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 124_689_355,
                end_exclusive: Some(124_689_358),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .nep141_events
            .lock()
            .await
            .get(&"token.honeybot.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![EventContext {
            transaction_id: "HJm31U2yLZ1WGPwokvkRWNZCp4yik6rMqREKJti625sq"
                .parse()
                .unwrap(),
            receipt_id: "GCzZi4thGK4XbiiALkDhquz3rqfnnJ81K2KNrFyUnAnP"
                .parse()
                .unwrap(),
            block_height: 124689356,
            block_timestamp_nanosec: 1722435140007941002
        }]
    );
}

#[tokio::test]
async fn detects_nep171() {
    let handler = TestHandler {
        ..Default::default()
    };

    let mut indexer = NewTokenIndexer::new(
        handler,
        fixture_rpc().await,
        TestStorage::default(),
        TestStorage::default(),
    );

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        IndexerOptions {
            warm_up_blocks: WARM_UP_BLOCKS,
            ..IndexerOptions::default_with_range(BlockRange::Range {
                start_inclusive: 132_278_273,
                end_exclusive: Some(132_278_276),
            })
        },
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .nep171_events
            .lock()
            .await
            .get(&"nearvember-nft.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![EventContext {
            transaction_id: "6yUHqvocviZn4NC8dX4XSbTsnoVN8Av2PDZWjYpTWha6"
                .parse()
                .unwrap(),
            receipt_id: "24FqRrjxTDLsnVQLsFZUdxZ1wScMmb6NBqCjZDHGRVNo"
                .parse()
                .unwrap(),
            block_height: 132278273,
            block_timestamp_nanosec: 1731127836703239828
        }]
    );
}
