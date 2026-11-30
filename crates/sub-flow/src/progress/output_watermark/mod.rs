// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	common::CommitVersion,
	interface::{catalog::object::ObjectId, store::SingleVersionRange},
	key::output_watermark::OutputWatermarkKey,
};
use reifydb_flow_async::transaction::output_watermark::{
	OutputWatermarkEntries, OutputWatermarkEntry, OutputWatermarks,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_single::SingleStore;
use reifydb_transaction::single::SingleTransaction;
use reifydb_value::{error::ValueError, value::datetime::DateTime};
use tracing::warn;

const HYDRATE_BATCH: u64 = 1024;

fn encode(entry: &OutputWatermarkEntry) -> EncodedPodRow {
	let mut bytes = Vec::with_capacity(16);
	bytes.extend_from_slice(&entry.output_watermark.to_millis().to_be_bytes());
	bytes.extend_from_slice(&entry.at.0.to_be_bytes());
	EncodedPodRow::new(&bytes)
}

fn decode(object: ObjectId, row: &EncodedPodRow) -> Option<OutputWatermarkEntry> {
	let bytes = row.body();
	if bytes.len() != 16 {
		return None;
	}
	Some(OutputWatermarkEntry {
		output: object,
		output_watermark: DateTime::from_millis(i64::from_be_bytes(bytes[..8].try_into().ok()?)),
		at: CommitVersion(u64::from_be_bytes(bytes[8..].try_into().ok()?)),
	})
}

pub fn persist(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	entries: &OutputWatermarkEntries,
) -> Result<(), ValueError> {
	if entries.is_empty() {
		return Ok(());
	}

	let anchor = OutputWatermarkKey::encoded(entries[0].output);
	let mut txn = single.begin_command_ranged(ctx, [&anchor], vec![OutputWatermarkKey::full_scan().encode()])?;
	for entry in entries {
		txn.set(vec![(OutputWatermarkKey::new(entry.output), encode(entry).into_bytes())])?;
	}
	txn.commit()?;
	Ok(())
}

pub fn sweep(ctx: &Arc<TransactionContext>, single: &SingleTransaction, output_watermarks: &OutputWatermarks) {
	if let Err(e) = try_sweep(ctx, single, output_watermarks) {
		warn!(error = %e, "failed to persist output output_watermarks; the next sweep writes them again");
	}
}

pub fn try_sweep(
	ctx: &Arc<TransactionContext>,
	single: &SingleTransaction,
	output_watermarks: &OutputWatermarks,
) -> Result<(), ValueError> {
	let Some((generation, entries)) = output_watermarks.unpersisted() else {
		return Ok(());
	};
	persist(ctx, single, &entries)?;
	output_watermarks.mark_persisted(generation);
	Ok(())
}

pub fn hydrate(ctx: &Arc<TransactionContext>, store: &SingleStore) -> Result<OutputWatermarkEntries, ValueError> {
	let mut out = Vec::new();
	let batch =
		SingleVersionRange::range_batch(store, ctx, OutputWatermarkKey::full_scan().encode(), HYDRATE_BATCH)?;
	for row in batch.items {
		let Some(key) = OutputWatermarkKey::decode(&row.key) else {
			continue;
		};
		if let Some(entry) = decode(key.object, EncodedPodRow::view(&row.bytes)) {
			out.push(entry);
		}
	}
	Ok(out)
}

#[cfg(test)]
mod tests;
