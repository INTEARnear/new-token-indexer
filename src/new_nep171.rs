use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use cached::proc_macro::cached;
use inindexer::{
    near_indexer_primitives::{
        types::{AccountId, BlockHeight},
        views::{ActionView, ReceiptEnumView},
    },
    near_utils::{EventLogData, NftBurnLog, NftMintLog, NftTransferLog},
    transaction_trees::{ExecutedReceipt, TransactionTree},
    StreamerMessage,
};
use near_min_api::{types::BlockId, QueryFinality, RpcClient};

use crate::{ContractEventHandler, EventContext};

pub struct Nep171Indexer {
    storage: Arc<dyn HandledNep171TokensStorage>,
    rpc_client: RpcClient,
    last_checked_event: HashMap<AccountId, Instant>,
}

impl Nep171Indexer {
    pub fn new(rpc_client: RpcClient, storage: impl HandledNep171TokensStorage + 'static) -> Self {
        Self {
            rpc_client,
            storage: Arc::new(storage),
            last_checked_event: HashMap::new(),
        }
    }

    pub async fn detect_nep171<T: ContractEventHandler + 'static>(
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
                        if is_nep171(&token_id, context.block_height, &rpc_client).await {
                            log::info!("Found NEP171: {token_id}");
                            storage.mark_handled(token_id.clone()).await;
                            handler.handle_new_nep171(token_id.clone(), context).await;
                        } else {
                            tokio::spawn(async move {
                                // Give RPC some time to catch up
                                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                                if !storage.is_already_indexed(&token_id).await
                                    && is_nep171(&token_id, context.block_height, &rpc_client).await
                                {
                                    log::info!("Found NEP171 with delay: {token_id}");
                                    storage.mark_handled(token_id.clone()).await;
                                    handler.handle_new_nep171(token_id.clone(), context).await;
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
            if EventLogData::<NftTransferLog>::deserialize(log).is_ok()
                || EventLogData::<NftBurnLog>::deserialize(log).is_ok()
                || EventLogData::<NftMintLog>::deserialize(log).is_ok()
            {
                self.last_checked_event
                    .insert(receipt.receipt.receipt.receiver_id.clone(), Instant::now());

                if !self
                    .storage
                    .is_already_indexed(&receipt.receipt.receipt.receiver_id)
                    .await
                    && is_nep171(
                        &receipt.receipt.receipt.receiver_id,
                        block.block.header.height,
                        &self.rpc_client,
                    )
                    .await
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
                        .handle_new_nep171(receipt.receipt.receipt.receiver_id.clone(), context)
                        .await;
                }
            }
        }
    }
}

#[cached(time = 300, key = "AccountId", convert = r#"{ account_id.clone() }"#)]
async fn is_nep171(
    account_id: &AccountId,
    block_height: BlockHeight,
    rpc_client: &RpcClient,
) -> bool {
    let metadata = rpc_client
        .call::<serde_json::Value>(
            account_id.clone(),
            "nft_metadata",
            serde_json::json!({}),
            QueryFinality::BlockId(BlockId::Height(block_height)),
        )
        .await;
    metadata.is_ok()
}

#[async_trait]
pub trait HandledNep171TokensStorage: Send + Sync {
    async fn is_already_indexed(&self, account_id: &AccountId) -> bool;
    async fn mark_handled(&self, account_id: AccountId);
}
