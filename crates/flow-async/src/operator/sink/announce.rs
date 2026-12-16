// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, read_fingerprint},
		shape::fingerprint::RowShapeFingerprint,
	},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, id::object::ViewId},
		change::Diff,
	},
	internal_err,
};
use reifydb_flow::txn::{Emit, FlowGet};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::{
	operator::sink::ringbuffer_view::codec::stored_rows,
	transaction::{FlowTransaction, deferred::DeferredTransaction},
};

pub(crate) fn announce_removed(
	txn: &mut DeferredTransaction,
	view: ViewId,
	keys: &[EncodedKey],
	rows: &[RowNumber],
) -> Result<(), ValueError> {
	if txn.captured.is_none() || keys.is_empty() {
		return Ok(());
	}
	let Some(definition) = txn.catalog().cache().find_view(view) else {
		return internal_err!("view {view:?} with rows cut by its ttl is not in the catalog cache");
	};
	let layout = view_layout(&definition)?;
	let stored = txn.get(keys)?;
	let mut by_shape: BTreeMap<RowShapeFingerprint, (Vec<RowNumber>, Vec<EncodedBytes>)> = BTreeMap::new();
	for (bytes, row) in stored.into_iter().zip(rows) {
		let Some(bytes) = bytes else {
			return internal_err!("view {view:?} row {row:?} cut by its ttl has no stored row to announce");
		};
		let (ids, encoded) = by_shape.entry(read_fingerprint(&bytes)).or_default();
		ids.push(*row);
		encoded.push(bytes);
	}
	for (fingerprint, (ids, encoded)) in by_shape {
		let Some(shape) = txn.catalog().cache().find_row_shape(fingerprint) else {
			return internal_err!("view {view:?} row shape {fingerprint:?} is not in the catalog cache");
		};
		txn.emit(view, ids.len(), |_| Ok(Diff::remove(stored_rows(&layout, &shape, &ids, &encoded))))?;
	}
	Ok(())
}
