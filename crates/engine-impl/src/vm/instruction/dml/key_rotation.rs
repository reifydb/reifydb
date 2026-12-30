// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, mem};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_flow::writer::primary_key::PrimaryKeyEncoder;
use reifydb_model::{
	error::diagnostic::index::primary_key_violation,
	interface::catalog::{id::index::IndexId, key::PrimaryKey},
	key::{any::TaggedKey, catalog::index::IndexEntryKey},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use super::context::TableTarget;

pub(crate) struct KeyRotation<'a> {
	target: &'a TableTarget<'a>,
	pk_def: &'a PrimaryKey,
	freed: BTreeSet<EncodedKey>,
	claimed: BTreeSet<EncodedKey>,
	removes: Vec<(TaggedKey, Option<EncodedBytes>)>,
	moves: Vec<TaggedKey>,
	sets: Vec<(TaggedKey, EncodedBytes)>,
}

impl<'a> KeyRotation<'a> {
	pub(crate) fn new(target: &'a TableTarget<'a>, pk_def: &'a PrimaryKey) -> Self {
		Self {
			target,
			pk_def,
			freed: BTreeSet::new(),
			claimed: BTreeSet::new(),
			removes: Vec::new(),
			moves: Vec::new(),
			sets: Vec::new(),
		}
	}

	pub(crate) fn rotate(
		&mut self,
		encoder: &PrimaryKeyEncoder,
		(pre_shape, pre_row): (&RowShape, &[u8]),
		(shape, new_row): (&RowShape, &[u8]),
		row_number: RowNumber,
	) -> Result<(), ValueError> {
		let entry = |key| IndexEntryKey::new(self.target.table.id, IndexId::primary(self.pk_def.id), key);
		let pre_key: TaggedKey = entry(encoder.encode(pre_shape, pre_row)).into();
		let post_key: TaggedKey = entry(encoder.encode(shape, new_row)).into();
		let pre_encoded = pre_key.encode();
		let post_encoded = post_key.encode();
		if pre_encoded != post_encoded {
			self.freed.insert(pre_encoded);
			self.removes.push((pre_key, None));
			self.moves.push(post_key.clone());
		}
		if !self.claimed.insert(post_encoded) {
			return Err(self.violation());
		}
		self.sets.push((post_key, EncodedPodRow::new(&u64::from(row_number).to_be_bytes()).into_bytes()));
		Ok(())
	}

	pub(crate) fn check(&mut self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		let mut moves = mem::take(&mut self.moves);
		moves.retain(|key| !self.freed.contains(&key.encode()));
		if txn.contains(&moves)?.contains(&true) {
			return Err(self.violation());
		}
		Ok(())
	}

	pub(crate) fn write(self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		txn.remove(self.removes)?;
		txn.set(self.sets)
	}

	fn violation(&self) -> ValueError {
		ValueError(Box::new(primary_key_violation(
			self.target.fragment.clone(),
			self.target.table.name.clone(),
			self.pk_def.columns.iter().map(|column| column.name.clone()).collect(),
		)))
	}
}
