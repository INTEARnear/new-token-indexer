use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use cached::proc_macro::cached;
use inindexer::{
    near_indexer_primitives::{
        types::AccountId,
        views::{ActionView, ReceiptEnumView},
    },
    near_utils::{EventLogData, FtBalance, FtBurnLog, FtMintLog, FtTransferLog},
    transaction_trees::{ExecutedReceipt, TransactionTree},
    StreamerMessage,
};
use near_min_api::{
    types::{Finality, U128},
    QueryFinality, RpcClient,
};
use serde::{Deserialize, Serialize};

use crate::{ContractEventHandler, EventContext};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FtMetadata {
    pub spec: String,
    pub name: String,
    pub symbol: String,
    pub icon: Option<String>,
    pub reference: Option<String>,
    pub reference_hash: Option<String>,
    pub decimals: u8,
}

pub struct Nep141Indexer {
    storage: Arc<dyn HandledNep141TokensStorage>,
    rpc_client: RpcClient,
    last_checked_event: HashMap<AccountId, Instant>,
}

impl Nep141Indexer {
    pub fn new(rpc_client: RpcClient, storage: impl HandledNep141TokensStorage + 'static) -> Self {
        Self {
            rpc_client,
            storage: Arc::new(storage),
            last_checked_event: HashMap::new(),
        }
    }

    pub async fn detect_nep141<T: ContractEventHandler + 'static>(
        &mut self,
        receipt: &ExecutedReceipt,
        tx: &TransactionTree,
        block: &StreamerMessage,
        handler: Arc<T>,
    ) {
        if let ReceiptEnumView::Action { actions, .. } = &receipt.receipt.receipt.receipt {
            for action in actions.iter() {
                if let ActionView::DeployContract { .. }
                | ActionView::UseGlobalContract { .. }
                | ActionView::UseGlobalContractByAccountId { .. }
                | ActionView::DeterministicStateInit { .. } = action
                {
                    if !self
                        .storage
                        .is_already_indexed(&receipt.receipt.receipt.receiver_id)
                        .await
                    {
                        let storage = Arc::clone(&self.storage);
                        let handler = Arc::clone(&handler);
                        let rpc_client = self.rpc_client.clone();
                        let context = EventContext {
                            transaction_id: tx.transaction.outcome.execution_outcome.id,
                            receipt_id: receipt.receipt.receipt.receipt_id,
                            block_height: block.block.header.height,
                            block_timestamp_nanosec: block.block.header.timestamp_nanosec as u128,
                        };
                        let token_id = receipt.receipt.receipt.receiver_id.clone();
                        if let Some((metadata, total_supply)) =
                            fetch_nep141(&token_id, &rpc_client).await
                        {
                            log::info!("Found NEP141: {token_id}");
                            storage.mark_handled(token_id.clone()).await;
                            handler
                                .handle_new_nep141(
                                    token_id.clone(),
                                    metadata,
                                    total_supply,
                                    context,
                                )
                                .await;
                        } else {
                            tokio::spawn(async move {
                                // Give RPC some time to catch up
                                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                                if storage.is_already_indexed(&token_id).await {
                                    return;
                                }
                                if let Some((metadata, total_supply)) =
                                    fetch_nep141(&token_id, &rpc_client).await
                                {
                                    log::info!("Found NEP141 with delay: {token_id}");
                                    storage.mark_handled(token_id.clone()).await;
                                    handler
                                        .handle_new_nep141(
                                            token_id.clone(),
                                            metadata,
                                            total_supply,
                                            context,
                                        )
                                        .await;
                                }
                            });
                        }
                    }
                }
            }
        }

        if let Some(last_checked) = self
            .last_checked_event
            .get(&receipt.receipt.receipt.receiver_id)
        {
            const EVENT_CHECK_INTERVAL: Duration = Duration::from_secs(30 * 60);

            if last_checked.elapsed() < EVENT_CHECK_INTERVAL {
                return;
            }
        }

        for log in receipt.receipt.execution_outcome.outcome.logs.iter() {
            if EventLogData::<FtTransferLog>::deserialize(log).is_ok()
                || EventLogData::<FtBurnLog>::deserialize(log).is_ok()
                || EventLogData::<FtMintLog>::deserialize(log).is_ok()
                || receipt
                    .receipt
                    .receipt
                    .receiver_id
                    .as_str()
                    .ends_with(".tkn.near")
                || receipt.receipt.receipt.receiver_id == "wrap.near"
            {
                self.last_checked_event
                    .insert(receipt.receipt.receipt.receiver_id.clone(), Instant::now());

                if self
                    .storage
                    .is_already_indexed(&receipt.receipt.receipt.receiver_id)
                    .await
                {
                    continue;
                }
                if let Some((metadata, total_supply)) =
                    fetch_nep141(&receipt.receipt.receipt.receiver_id, &self.rpc_client).await
                {
                    self.storage
                        .mark_handled(receipt.receipt.receipt.receiver_id.clone())
                        .await;
                    let context = EventContext {
                        transaction_id: tx.transaction.outcome.execution_outcome.id,
                        receipt_id: receipt.receipt.receipt.receipt_id,
                        block_height: block.block.header.height,
                        block_timestamp_nanosec: block.block.header.timestamp_nanosec as u128,
                    };
                    handler
                        .handle_new_nep141(
                            receipt.receipt.receipt.receiver_id.clone(),
                            metadata,
                            total_supply,
                            context,
                        )
                        .await;
                }
            }
        }
    }
}

#[cached(time = 300, key = "AccountId", convert = r#"{ account_id.clone() }"#)]
async fn fetch_nep141(
    account_id: &AccountId,
    rpc_client: &RpcClient,
) -> Option<(FtMetadata, FtBalance)> {
    let metadata = rpc_client
        .call::<FtMetadata>(
            account_id.clone(),
            "ft_metadata",
            serde_json::json!({}),
            QueryFinality::Finality(Finality::None),
        )
        .await
        .ok()?;
    let total_supply = rpc_client
        .call::<U128>(
            account_id.clone(),
            "ft_total_supply",
            serde_json::json!({}),
            QueryFinality::Finality(Finality::None),
        )
        .await
        .ok()?;
    Some((metadata, total_supply.0))
}

#[async_trait]
pub trait HandledNep141TokensStorage: Send + Sync {
    async fn is_already_indexed(&self, account_id: &AccountId) -> bool;
    async fn mark_handled(&self, account_id: AccountId);
}
