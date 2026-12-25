// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::LeBytes,
	reifydb_assertions,
	value::{constraint::Constraint, dictionary::DictionaryEntryId, value_type::ValueType},
};

use crate::row::{bytes::RowBuilder, shape::RowShape};

impl RowShape {
	pub fn set_dictionary_id(&self, row: &mut impl RowBuilder, index: usize, entry: &DictionaryEntryId) {
		reifydb_assertions! {
			assert!(
				row.len() >= self.total_static_size(),
				"row/shape size mismatch: row.len()={} < total_static_size()={}",
				row.len(),
				self.total_static_size()
			);
			assert!(matches!(self.fields()[index].constraint.get_type(), ValueType::DictionaryId(_)));
		}
		self.field_writer(index).write_id(row, entry);
	}

	pub fn get_dictionary_id(&self, row: &[u8], index: usize) -> DictionaryEntryId {
		let field = &self.fields()[index];
		reifydb_assertions! {
			assert!(
				row.len() >= self.total_static_size(),
				"row/shape size mismatch: row.len()={} < total_static_size()={}",
				row.len(),
				self.total_static_size()
			);
			assert!(matches!(field.constraint.get_type(), ValueType::DictionaryId(_)));
		}
		let id_type = match field.constraint.constraint() {
			Some(Constraint::Dictionary(_, id_type)) => id_type.clone(),
			_ => ValueType::Uint32,
		};
		let slot = &row[field.offset as usize..];
		let raw: u128 = match id_type {
			ValueType::Uint8 => u8::read_le(slot) as u128,
			ValueType::Uint16 => u16::read_le(slot) as u128,
			ValueType::Uint64 => u64::read_le(slot) as u128,
			ValueType::Uint128 => u128::read_le(slot),
			_ => u32::read_le(slot) as u128,
		};
		DictionaryEntryId::from_u128(raw, id_type).unwrap()
	}

	pub fn try_get_dictionary_id(&self, row: &[u8], index: usize) -> Option<DictionaryEntryId> {
		if self.is_defined(row, index)
			&& matches!(self.fields()[index].constraint.get_type(), ValueType::DictionaryId(_))
		{
			Some(self.get_dictionary_id(row, index))
		} else {
			None
		}
	}
}
