// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	key::encoded::EncodedKey,
	reader::Reader,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
	writer::Writer,
};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	actors::pending::PendingWrite,
	delta::RemoveVisibility,
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	state::batch::StateBatch,
};
use reifydb_value::{count::Count, util::cowvec::CowVec, value::row_number::RowNumber};

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout, read_count, unknown_tag, write_count},
	hash::fnv,
};

const OP_NONE: u8 = 0;
const OP_SET: u8 = 1;
const OP_REMOVE: u8 = 2;
const REMOVE_SILENT: u8 = 0;
const REMOVE_ANNOUNCED: u8 = 1;
const REMOVE_UNOBSERVED: u8 = 2;
const SLOT_BYTES_MIN: usize = 6;

impl PortLayout for OperatorId {
	const LAYOUT: u64 = fnv("OperatorId");
}

impl PortEncode for OperatorId {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.0.encode(writer)
	}
}

impl PortDecode<'_> for OperatorId {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u64().map(OperatorId)
	}
}

impl PortLayout for RowNumber {
	const LAYOUT: u64 = fnv("RowNumber");
}

impl PortEncode for RowNumber {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.0.encode(writer)
	}
}

impl PortDecode<'_> for RowNumber {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u64().map(RowNumber)
	}
}

impl PortLayout for KeyspaceId {
	const LAYOUT: u64 = fnv("KeyspaceId");
}

impl PortEncode for KeyspaceId {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.u8(self.0);
		Ok(())
	}
}

impl PortDecode<'_> for KeyspaceId {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u8().map(KeyspaceId)
	}
}

impl PortLayout for KeyspaceMask {
	const LAYOUT: u64 = fnv("KeyspaceMask");
}

impl PortEncode for KeyspaceMask {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.bits().encode(writer)
	}
}

impl PortDecode<'_> for KeyspaceMask {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.u64().map(KeyspaceMask::from_bits)
	}
}

impl PortLayout for GroupId {
	const LAYOUT: u64 = fnv("GroupId");
}

impl PortEncode for GroupId {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.bytes(self.as_bytes());
		Ok(())
	}
}

impl PortDecode<'_> for GroupId {
	const BYTES_MIN: usize = GroupId::WIDTH;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let mut bytes = [0; GroupId::WIDTH];
		bytes.copy_from_slice(reader.take(GroupId::WIDTH)?);
		Ok(GroupId::from_bytes(bytes))
	}
}

impl PortLayout for EncodedKey {
	const LAYOUT: u64 = fnv("EncodedKey");
}

impl PortEncode for EncodedKey {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_slice().encode(writer)
	}
}

impl PortDecode<'_> for EncodedKey {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		<&[u8]>::decode(reader).map(EncodedKey::new)
	}
}

impl PortLayout for GroupStateKey {
	const LAYOUT: u64 = fnv("GroupStateKey");
}

impl PortEncode for GroupStateKey {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_slice().encode(writer)
	}
}

impl PortDecode<'_> for GroupStateKey {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		GroupStateKey::from_framed(EncodedKey::decode(reader)?).ok_or_else(|| {
			DecodeError::InvalidData(format!("state key at byte {offset} names no group and keyspace"))
		})
	}
}

impl PortLayout for EncodedPodRow {
	const LAYOUT: u64 = fnv("EncodedPodRow");
}

impl PortEncode for EncodedPodRow {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.as_slice().encode(writer)
	}
}

impl PortDecode<'_> for EncodedPodRow {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		<&[u8]>::decode(reader).map(EncodedPodRow::new)
	}
}

impl PortLayout for StateBatch {
	const LAYOUT: u64 = fnv("StateBatch");
}

impl PortEncode for StateBatch {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		write_count(self.len(), writer)?;
		for slot in 0..self.len() {
			self.key(slot).encode(writer)?;
			self.value(slot).encode(writer)?;
			encode_op(self.op(slot), writer)?;
		}
		Ok(())
	}
}

fn encode_op(op: Option<&PendingWrite>, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
	match op {
		None => writer.u8(OP_NONE),
		Some(PendingWrite::Set(bytes)) => {
			writer.u8(OP_SET);
			bytes.as_slice().encode(writer)?;
		}
		Some(PendingWrite::Remove {
			announce,
		}) => {
			writer.u8(OP_REMOVE);
			writer.u8(match announce {
				RemoveVisibility::Silent => REMOVE_SILENT,
				RemoveVisibility::Announced => REMOVE_ANNOUNCED,
				RemoveVisibility::Unobserved => REMOVE_UNOBSERVED,
			});
		}
	}
	Ok(())
}

impl PortDecode<'_> for StateBatch {
	const BYTES_MIN: usize = 4;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let count = read_count(reader, SLOT_BYTES_MIN)?;
		let mut keys = Vec::with_capacity(count);
		let mut values = Vec::with_capacity(count);
		let mut ops = Vec::with_capacity(count);
		for _ in 0..count {
			keys.push(PortDecode::decode(reader)?);
			values.push(PortDecode::decode(reader)?);
			ops.push(decode_op(reader)?);
		}
		StateBatch::from_parts(keys, values, ops)
			.map_err(|error| DecodeError::InvalidData(format!("state batch is not valid: {error}")))
	}
}

fn decode_op(reader: &mut Reader<'_>) -> Result<Option<PendingWrite>, DecodeError> {
	let offset = reader.offset();
	match reader.u8()? {
		OP_NONE => Ok(None),
		OP_SET => {
			let bytes = Vec::decode(reader)?;
			Ok(Some(PendingWrite::Set(EncodedBytes(CowVec::new(bytes)))))
		}
		OP_REMOVE => Ok(Some(PendingWrite::Remove {
			announce: decode_visibility(reader)?,
		})),
		tag => Err(unknown_tag("batch op", tag, offset)),
	}
}

fn decode_visibility(reader: &mut Reader<'_>) -> Result<RemoveVisibility, DecodeError> {
	let offset = reader.offset();
	match reader.u8()? {
		REMOVE_SILENT => Ok(RemoveVisibility::Silent),
		REMOVE_ANNOUNCED => Ok(RemoveVisibility::Announced),
		REMOVE_UNOBSERVED => Ok(RemoveVisibility::Unobserved),
		tag => Err(unknown_tag("remove visibility", tag, offset)),
	}
}

impl PortLayout for ForgetPassOutcome {
	const LAYOUT: u64 = fnv("ForgetPassOutcome");
}

impl PortEncode for ForgetPassOutcome {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.removed.as_u64().encode(writer)?;
		self.more.encode(writer)
	}
}

impl PortDecode<'_> for ForgetPassOutcome {
	const BYTES_MIN: usize = 9;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(ForgetPassOutcome {
			removed: Count::new(reader.u64()?),
			more: PortDecode::decode(reader)?,
		})
	}
}
