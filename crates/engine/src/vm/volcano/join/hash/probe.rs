// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::RecordBatch;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::{error::ValueError, fragment::Fragment, value::system_columns::user_columns};

use crate::vm::volcano::{
	join::{
		common::user_views,
		hash::{KeyTable, equi::EquiKeyPair},
	},
	key_rows::join_keys,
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

pub(crate) fn key_table(build_columns: &RecordBatch, key_indices: &[usize]) -> Result<KeyTable, ValueError> {
	let mut hash_table: KeyTable = HashMap::new();
	if user_columns(build_columns).next().is_none() {
		return Ok(hash_table);
	}
	let views = user_views(build_columns)?;
	for (j, key) in join_keys(&views, key_indices, build_columns.num_rows())?.into_iter().enumerate() {
		if let Some(key) = key {
			hash_table.entry(key).or_default().push(j);
		}
	}
	Ok(hash_table)
}

pub(crate) fn probe_key_rows(
	probe: &RecordBatch,
	key_indices: &[usize],
) -> Result<Vec<Option<EncodedKey>>, ValueError> {
	join_keys(&user_views(probe)?, key_indices, probe.num_rows())
}

pub(crate) fn matches_for_probe_row(
	hash_table: &KeyTable,
	probe_keys: &[Option<EncodedKey>],
	probe_row_idx: usize,
) -> Vec<usize> {
	match &probe_keys[probe_row_idx] {
		Some(key) => hash_table.get(key).cloned().unwrap_or_default(),
		None => Vec::new(),
	}
}
