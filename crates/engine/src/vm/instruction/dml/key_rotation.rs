// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_model::{
	error::diagnostic::index::primary_key_violation,
	interface::catalog::{id::index::IndexId, key::PrimaryKey},
	key::{any::TaggedKey, catalog::index::IndexEntryKey},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, return_error, value::row_number::RowNumber};

use super::{context::TableTarget, primary_key::PrimaryKeyEncoder};

#[derive(Default)]
pub(crate) struct KeyRotation {
	removed: BTreeSet<EncodedKey>,
	added: BTreeSet<EncodedKey>,
	removes: Vec<(TaggedKey, Option<EncodedBytes>)>,
	sets: Vec<(TaggedKey, EncodedBytes)>,
}

impl KeyRotation {
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn rotate(
		&mut self,
		txn: &mut Transaction<'_>,
		target: &TableTarget<'_>,
		shape: &RowShape,
		pre_shape: &RowShape,
		pk_def: &PrimaryKey,
		encoder: &PrimaryKeyEncoder,
		pre_row: &[u8],
		new_row: &[u8],
		row_number: RowNumber,
	) -> Result<(), ValueError> {
		let index = IndexId::primary(pk_def.id);
		let pre_key: TaggedKey =
			IndexEntryKey::new(target.table.id, index, encoder.encode(pre_shape, pre_row)).into();
		let post_key: TaggedKey =
			IndexEntryKey::new(target.table.id, index, encoder.encode(shape, new_row)).into();
		let pre_encoded = pre_key.encode();
		let post_encoded = post_key.encode();
		if pre_encoded != post_encoded {
			self.added.remove(&pre_encoded);
			self.removed.insert(pre_encoded);
			self.removes.push((pre_key, None));

			let taken = if self.added.contains(&post_encoded) {
				true
			} else if self.removed.contains(&post_encoded) {
				false
			} else {
				txn.contains(&[post_key.clone()])?[0]
			};
			if taken {
				let key_columns = pk_def.columns.iter().map(|c| c.name.clone()).collect();
				return_error!(primary_key_violation(
					target.fragment.clone(),
					target.table.name.clone(),
					key_columns
				));
			}
		}
		self.removed.remove(&post_encoded);
		self.added.insert(post_encoded);
		self.sets.push((post_key, EncodedPodRow::new(&u64::from(row_number).to_be_bytes()).into_bytes()));
		Ok(())
	}

	pub(crate) fn write(self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		txn.remove(self.removes)?;
		txn.set(self.sets)
	}
}
