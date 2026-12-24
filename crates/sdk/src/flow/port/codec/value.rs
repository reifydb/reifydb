// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::HashMap};

use reifydb_codec::{
	constraint::{decode_type_constraint_info, encode_type_constraint_info},
	error::{DecodeError, EncodeError},
	reader::Reader,
	value::{decode_value_from, encode_value_into},
	writer::Writer,
};
use reifydb_value::value::{
	Value,
	constraint::TypeConstraint,
	dictionary::{DictionaryEntryId, DictionaryId},
};

use crate::flow::{
	operator::view::in_process::DictionaryValues,
	port::{
		codec::{PortDecode, PortEncode, PortLayout, read_count, unknown_tag, write_count},
		hash::fnv,
	},
};

const ENTRY_BYTES_MIN: usize = 3;
const COLUMN_BYTES_MIN: usize = 12;

impl PortLayout for DictionaryId {
	const LAYOUT: u64 = fnv("DictionaryId");
}

impl PortEncode for DictionaryId {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.0.encode(writer)
	}
}

impl PortDecode<'_> for DictionaryId {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u64().map(DictionaryId)
	}
}

impl PortLayout for Value {
	const LAYOUT: u64 = fnv("Value");
}

impl PortEncode for Value {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		encode_value_into(writer, self)
	}
}

impl PortDecode<'_> for Value {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		decode_value_from(reader)
	}
}

impl PortLayout for TypeConstraint {
	const LAYOUT: u64 = fnv("TypeConstraint");
}

impl PortEncode for TypeConstraint {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		encode_type_constraint_info(writer, self)
	}
}

impl PortDecode<'_> for TypeConstraint {
	const BYTES_MIN: usize = 2;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		decode_type_constraint_info(reader)
	}
}

impl PortLayout for DictionaryEntryId {
	const LAYOUT: u64 = fnv("DictionaryEntryId");
}

impl PortEncode for DictionaryEntryId {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.u8(width(self));
		match self {
			DictionaryEntryId::U8(id) => writer.u8(*id),
			DictionaryEntryId::U16(id) => writer.bytes(&id.to_le_bytes()),
			DictionaryEntryId::U32(id) => writer.bytes(&id.to_le_bytes()),
			DictionaryEntryId::U64(id) => writer.bytes(&id.to_le_bytes()),
			DictionaryEntryId::U128(id) => writer.bytes(&id.to_le_bytes()),
		}
		Ok(())
	}
}

impl PortDecode<'_> for DictionaryEntryId {
	const BYTES_MIN: usize = 2;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			1 => reader.u8().map(DictionaryEntryId::U8),
			2 => reader.u16().map(DictionaryEntryId::U16),
			4 => reader.u32().map(DictionaryEntryId::U32),
			8 => reader.u64().map(DictionaryEntryId::U64),
			16 => reader.u128().map(DictionaryEntryId::U128),
			tag => Err(unknown_tag("dictionary entry width", tag, offset)),
		}
	}
}

fn width(id: &DictionaryEntryId) -> u8 {
	match id {
		DictionaryEntryId::U8(_) => 1,
		DictionaryEntryId::U16(_) => 2,
		DictionaryEntryId::U32(_) => 4,
		DictionaryEntryId::U64(_) => 8,
		DictionaryEntryId::U128(_) => 16,
	}
}

fn entry_order(left: &DictionaryEntryId, right: &DictionaryEntryId) -> Ordering {
	(width(left), left.to_u128()).cmp(&(width(right), right.to_u128()))
}

impl PortLayout for DictionaryValues {
	const LAYOUT: u64 = fnv("DictionaryValues");
}

impl PortEncode for DictionaryValues {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let mut columns: Vec<_> = self.iter().collect();
		columns.sort_unstable_by_key(|(position, _)| **position);
		write_count(columns.len(), writer)?;
		for (position, entries) in columns {
			position.encode(writer)?;
			encode_entries(entries, writer)?;
		}
		Ok(())
	}
}

fn encode_entries(entries: &HashMap<DictionaryEntryId, Value>, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
	let mut sorted: Vec<_> = entries.iter().collect();
	sorted.sort_unstable_by(|(left, _), (right, _)| entry_order(left, right));
	write_count(sorted.len(), writer)?;
	for (id, value) in sorted {
		id.encode(writer)?;
		value.encode(writer)?;
	}
	Ok(())
}

impl PortDecode<'_> for DictionaryValues {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let count = read_count(reader, COLUMN_BYTES_MIN)?;
		let mut columns = DictionaryValues::with_capacity(count);
		let mut previous = None;
		for _ in 0..count {
			let position = usize::decode(reader)?;
			if previous.is_some_and(|previous| previous >= position) {
				return Err(DecodeError::InvalidData(format!(
					"dictionary column {position} is out of order"
				)));
			}
			previous = Some(position);
			columns.insert(position, decode_entries(reader)?);
		}
		Ok(columns)
	}
}

fn decode_entries(reader: &mut Reader<'_>) -> Result<HashMap<DictionaryEntryId, Value>, DecodeError> {
	let count = read_count(reader, ENTRY_BYTES_MIN)?;
	let mut entries = HashMap::with_capacity(count);
	let mut previous = None;
	for _ in 0..count {
		let id = DictionaryEntryId::decode(reader)?;
		if previous.is_some_and(|previous| entry_order(&previous, &id).is_ge()) {
			return Err(DecodeError::InvalidData(format!("dictionary entry {id:?} is out of order")));
		}
		previous = Some(id);
		entries.insert(id, Value::decode(reader)?);
	}
	Ok(entries)
}
