// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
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
		// SAFETY: row.len() >= total_static_size() puts the slot at field.offset inside the row and it is at
		// least as wide as the id type read; the unsigned targets have no invalid bit patterns.
		unsafe {
			let ptr = row.as_ptr().add(field.offset as usize);
			let raw: u128 = match id_type {
				ValueType::Uint8 => ptr.read_unaligned() as u128,
				ValueType::Uint16 => (ptr as *const u16).read_unaligned() as u128,
				ValueType::Uint32 => (ptr as *const u32).read_unaligned() as u128,
				ValueType::Uint64 => (ptr as *const u64).read_unaligned() as u128,
				ValueType::Uint128 => (ptr as *const u128).read_unaligned(),
				_ => (ptr as *const u32).read_unaligned() as u128,
			};
			DictionaryEntryId::from_u128(raw, id_type).unwrap()
		}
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
