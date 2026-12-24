// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	row::{
		layout::{LayoutColumn, RowLayout},
		view::{RowHeader, RowOverlayIndex, RowSlot},
	},
	typeinfo::{decode_value_type, encode_value_type},
	writer::Writer,
};
use reifydb_value::value::{constraint::bytes::FieldBytes, sumtype::SumTypeId, value_type::field::FieldType};

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout, read_items, unknown_tag},
	hash::fnv,
};

const SLOT_BASE: u8 = 0;
const SLOT_OVERLAY: u8 = 1;
const SLOT_HEADER_TIME: u8 = 2;
const SLOT_HEADER_SEQUENCE: u8 = 3;

impl PortLayout for RowLayout {
	const LAYOUT: u64 = fnv("RowLayout");
}

impl PortEncode for RowLayout {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.columns().encode(writer)
	}
}

impl PortDecode<'_> for RowLayout {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		read_items(reader).map(RowLayout::new)
	}
}

impl PortEncode for LayoutColumn {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.name.encode(writer)?;
		self.field_type.encode(writer)?;
		self.slot.encode(writer)
	}
}

impl PortDecode<'_> for LayoutColumn {
	const BYTES_MIN: usize = 12;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(LayoutColumn {
			name: PortDecode::decode(reader)?,
			field_type: PortDecode::decode(reader)?,
			slot: PortDecode::decode(reader)?,
		})
	}
}

impl PortEncode for FieldType {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let FieldType {
			value_type,
			optional,
			bytes_max,
			dictionary_id,
			sumtype,
			none_only,
		} = self;
		encode_value_type(writer, value_type)?;
		optional.encode(writer)?;
		bytes_max.map(FieldBytes::bytes).encode(writer)?;
		dictionary_id.encode(writer)?;
		sumtype.map(|id| id.0).encode(writer)?;
		none_only.encode(writer)
	}
}

impl PortDecode<'_> for FieldType {
	const BYTES_MIN: usize = 6;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(FieldType {
			value_type: decode_value_type(reader)?,
			optional: PortDecode::decode(reader)?,
			bytes_max: Option::<u32>::decode(reader)?.map(FieldBytes::new),
			dictionary_id: PortDecode::decode(reader)?,
			sumtype: Option::<u64>::decode(reader)?.map(SumTypeId),
			none_only: PortDecode::decode(reader)?,
		})
	}
}

impl PortEncode for RowSlot {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		match self {
			RowSlot::Base {
				base,
				index,
			} => {
				writer.u8(SLOT_BASE);
				writer.u8(*base);
				writer.bytes(&index.to_le_bytes());
			}
			RowSlot::Overlay(index) => {
				let index = usize::from(*index);
				let Ok(index) = u16::try_from(index) else {
					return Err(EncodeError::Serialization(format!(
						"overlay index {index} does not fit 16 bits"
					)));
				};
				writer.u8(SLOT_OVERLAY);
				writer.bytes(&index.to_le_bytes());
			}
			RowSlot::Header {
				base,
				value,
			} => {
				writer.u8(match value {
					RowHeader::Time => SLOT_HEADER_TIME,
					RowHeader::Sequence => SLOT_HEADER_SEQUENCE,
				});
				writer.u8(*base);
			}
		}
		Ok(())
	}
}

impl PortDecode<'_> for RowSlot {
	const BYTES_MIN: usize = 2;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		match reader.u8()? {
			SLOT_BASE => Ok(RowSlot::Base {
				base: reader.u8()?,
				index: reader.u16()?,
			}),
			SLOT_OVERLAY => {
				let index = RowOverlayIndex::try_from(usize::from(reader.u16()?));
				index.map(RowSlot::Overlay).map_err(|error| DecodeError::InvalidData(error.to_string()))
			}
			SLOT_HEADER_TIME => Ok(RowSlot::Header {
				base: reader.u8()?,
				value: RowHeader::Time,
			}),
			SLOT_HEADER_SEQUENCE => Ok(RowSlot::Header {
				base: reader.u8()?,
				value: RowHeader::Sequence,
			}),
			tag => Err(unknown_tag("row slot", tag, offset)),
		}
	}
}
