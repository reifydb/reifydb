// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_row::{RowConverter, Rows};
use reifydb_core::internal_error;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{system_columns::user_columns, value_type::ValueType},
};

use crate::vm::volcano::{
	join::{
		common::user_key_columns,
		hash::{KeyTable, equi::EquiKeyPair},
	},
	key_rows::{key_arrays, key_rows},
};

pub(crate) struct ProbeSlot {
	pub(crate) columns: RecordBatch,
	pub(crate) picks: Vec<usize>,
}

pub(crate) fn picked(slots: &mut [ProbeSlot]) -> &mut Vec<usize> {
	&mut slots.last_mut().expect("the probe batch owning this row is registered before the row is picked").picks
}

type KeyNamePairs = Vec<(String, Fragment)>;

pub(crate) fn split_key_names(pairs: &[EquiKeyPair]) -> (KeyNamePairs, KeyNamePairs) {
	let left = pairs.iter().map(|p| (p.left_col_name.clone(), p.left_fragment.clone())).collect();
	let right = pairs.iter().map(|p| (p.right_col_name.clone(), p.right_fragment.clone())).collect();
	(left, right)
}

pub(crate) fn key_table(
	build_columns: &RecordBatch,
	key_indices: &[usize],
	targets: &[ValueType],
) -> Result<(Option<RowConverter>, KeyTable), ValueError> {
	let mut hash_table: KeyTable = HashMap::new();
	if user_columns(build_columns).next().is_none() {
		return Ok((None, hash_table));
	}
	let (converter, arrays) = key_rows(&user_key_columns(build_columns, key_indices), targets)?;
	let rows =
		converter.convert_columns(&arrays).map_err(|e| internal_error!("Failed to build join keys: {}", e))?;
	for j in 0..build_columns.num_rows() {
		if arrays.iter().any(|array| array.is_null(j)) {
			continue;
		}
		let key = rows.row(j);
		match hash_table.get_mut(key.as_ref()) {
			Some(indices) => indices.push(j),
			None => {
				hash_table.insert(Box::from(key.as_ref()), vec![j]);
			}
		}
	}
	Ok((Some(converter), hash_table))
}

pub(crate) fn probe_key_rows(
	converter: Option<&RowConverter>,
	probe: &RecordBatch,
	key_indices: &[usize],
	targets: &[ValueType],
) -> Result<Option<(Rows, Vec<ArrayRef>)>, ValueError> {
	let Some(converter) = converter else {
		return Ok(None);
	};
	let arrays = key_arrays(&user_key_columns(probe, key_indices), targets);
	let rows =
		converter.convert_columns(&arrays).map_err(|e| internal_error!("Failed to build join keys: {}", e))?;
	Ok(Some((rows, arrays)))
}

pub(crate) fn matches_for_probe_row(
	hash_table: &KeyTable,
	probe_keys: Option<&(Rows, Vec<ArrayRef>)>,
	probe_row_idx: usize,
) -> Vec<usize> {
	match probe_keys {
		Some((rows, arrays)) if !arrays.iter().any(|array| array.is_null(probe_row_idx)) => {
			hash_table.get(rows.row(probe_row_idx).as_ref()).cloned().unwrap_or_default()
		}
		_ => Vec::new(),
	}
}
