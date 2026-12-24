// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};

pub mod change;
pub mod config;
pub mod descriptor;
pub mod diagnostic;
pub mod layout;
pub mod metrics;
pub mod row;
pub mod standard;
pub mod state;
pub mod timer;
pub mod value;

pub const LEAF_CODEC_VERSION: u64 = 1;

pub trait PortLayout {
	const LAYOUT: u64;
}

pub trait PortEncode {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError>;
}

pub trait PortDecode<'wire>: Sized {
	const BYTES_MIN: usize;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError>;
}

pub(crate) fn write_count(count: usize, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
	let Ok(count) = u32::try_from(count) else {
		return Err(EncodeError::Serialization(format!("a port message cannot carry a count of {count}")));
	};
	writer.bytes(&count.to_le_bytes());
	Ok(())
}

pub(crate) fn read_count(reader: &mut Reader<'_>, item_bytes_min: usize) -> Result<usize, DecodeError> {
	let count = reader.u32()?;
	let remaining = reader.remaining();
	let fits = usize::try_from(count)
		.ok()
		.filter(|count| count.checked_mul(item_bytes_min.max(1)).is_some_and(|needed| needed <= remaining));
	fits.ok_or_else(|| {
		DecodeError::InvalidData(format!(
			"count {count} of items of at least {} bytes exceeds the {remaining} bytes left",
			item_bytes_min.max(1)
		))
	})
}

pub(crate) fn read_items<'wire, T>(reader: &mut Reader<'wire>) -> Result<Vec<T>, DecodeError>
where
	T: PortDecode<'wire>,
{
	let count = read_count(reader, T::BYTES_MIN)?;
	let mut items = Vec::with_capacity(count);
	for _ in 0..count {
		items.push(T::decode(reader)?);
	}
	Ok(items)
}

pub fn unknown_tag(what: &str, tag: u8, offset: usize) -> DecodeError {
	DecodeError::InvalidData(format!("unknown {what} tag {tag} at byte {offset}"))
}
