// Copyright 2026 EmeraldPay Ltd
//
// Licensed under the Apache License, Version 2.0

//! Making sure that a transaction receipt belongs to the block being archived.
//!
//! A receipt can be requested only by the transaction hash, while during a re-org the same transaction may be
//! in different blocks on different nodes. Its receipt depends on the block (status, gas, logs and their indexes),
//! so a call routed to a node on another fork gives a valid receipt that doesn't fit the rest of the archived block.

use std::future::Future;
use std::time::Duration;
use alloy::primitives::{BlockHash, TxHash};
use anyhow::{anyhow, Result};
use serde::Deserialize;
use crate::blockchain::ethereum::retry_not_null;
use crate::blockchain::parse_json_response;
use crate::metrics::FetchedData;

/// The transaction and the block it's executed in, which together identify a receipt.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptLocation {
    pub transaction_hash: TxHash,
    pub block_hash: BlockHash,
}

impl ReceiptLocation {
    /// Fetch the receipt, retrying while the upstream doesn't have it or has the one from another block.
    ///
    /// Both cases are the same transient state: the routed node hasn't got to the expected block yet.
    pub async fn fetch_expected<F, Fut>(
        &self,
        strategy: Box<dyn Iterator<Item = Duration> + Send>,
        blockchain: &str,
        fetch: F,
    ) -> Result<Vec<u8>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Vec<u8>>>,
    {
        retry_not_null(
            strategy,
            FetchedData::Receipt,
            blockchain,
            || format!("Receipt of transaction 0x{:x} at block 0x{:x}", self.transaction_hash, self.block_hash),
            || async {
                let receipt = fetch().await?;
                if receipt != b"null" {
                    self.verify(&receipt)?;
                }
                Ok(receipt)
            },
        ).await
    }

    /// Fail if the receipt JSON is for another transaction or from another block.
    fn verify(&self, receipt: &[u8]) -> Result<()> {
        let actual: ReceiptLocation = parse_json_response(receipt)?;
        if &actual != self {
            tracing::debug!(expected = ?self, actual = ?actual, "Receipt from another block");
            return Err(anyhow!(
                "Got receipt of transaction 0x{:x} from block 0x{:x}",
                actual.transaction_hash, actual.block_hash
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use super::*;

    fn location(block: u8) -> ReceiptLocation {
        ReceiptLocation {
            transaction_hash: TxHash::repeat_byte(0xaa),
            block_hash: BlockHash::repeat_byte(block),
        }
    }

    fn receipt(location: &ReceiptLocation) -> Vec<u8> {
        format!(
            r#"{{"transactionHash":"0x{:x}","blockHash":"0x{:x}","status":"0x1","logs":[]}}"#,
            location.transaction_hash, location.block_hash
        ).into_bytes()
    }

    /// Fetch the receipt at block `1` from the upstreams giving the `responses` one after another,
    /// with no more attempts than there are responses.
    async fn fetch(responses: Vec<Vec<u8>>) -> Result<Vec<u8>> {
        let retries = responses.len() - 1;
        let responses = RefCell::new(responses.into_iter());
        location(1).fetch_expected(
            Box::new(std::iter::repeat(Duration::ZERO).take(retries)),
            "ETH",
            || async { Ok(responses.borrow_mut().next().unwrap()) },
        ).await
    }

    #[tokio::test]
    async fn accepts_receipt_from_expected_block() {
        let expected = receipt(&location(1));

        let actual = fetch(vec![expected.clone()]).await.unwrap();

        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn retries_until_receipt_is_from_expected_block() {
        let expected = receipt(&location(1));

        let actual = fetch(vec![
            receipt(&location(2)),
            b"null".to_vec(),
            expected.clone(),
        ]).await.unwrap();

        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn fails_when_receipt_is_always_from_another_block() {
        let other = receipt(&location(2));

        let result = fetch(vec![other.clone(), other]).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fails_on_receipt_of_another_transaction() {
        let other = ReceiptLocation { transaction_hash: TxHash::repeat_byte(0xbb), ..location(1) };

        let result = fetch(vec![receipt(&other)]).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fails_on_receipt_without_block() {
        let pending = format!(r#"{{"transactionHash":"0x{:x}","blockHash":null}}"#, location(1).transaction_hash);

        let result = fetch(vec![pending.into_bytes()]).await;

        assert!(result.is_err());
    }
}
