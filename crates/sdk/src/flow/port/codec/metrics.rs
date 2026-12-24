// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};
use reifydb_model::metrics::heap::{DropCounts, OperatorSample, StateMemory};
use reifydb_value::{byte_size::ByteSize, count::Count};

use crate::flow::port::{
	codec::{PortDecode, PortEncode, PortLayout},
	hash::fnv,
};

impl PortLayout for OperatorSample {
	const LAYOUT: u64 = fnv("OperatorSample");
}

impl PortEncode for OperatorSample {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		let OperatorSample {
			memory,
			row_number_cache,
			drops,
		} = self;
		memory.encode(writer)?;
		row_number_cache.encode(writer)?;
		let DropCounts {
			inserts_past_seal,
			updates_past_seal,
			removes_past_seal,
			rows_in_sealed_windows,
			changes_past_immutable,
			refused_session_rows,
			removes_of_forgotten_distinct,
		} = drops;
		inserts_past_seal.encode(writer)?;
		updates_past_seal.encode(writer)?;
		removes_past_seal.encode(writer)?;
		rows_in_sealed_windows.encode(writer)?;
		changes_past_immutable.encode(writer)?;
		refused_session_rows.encode(writer)?;
		removes_of_forgotten_distinct.encode(writer)
	}
}

impl PortDecode<'_> for OperatorSample {
	const BYTES_MIN: usize = 9;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(OperatorSample {
			memory: PortDecode::decode(reader)?,
			row_number_cache: PortDecode::decode(reader)?,
			drops: DropCounts {
				inserts_past_seal: PortDecode::decode(reader)?,
				updates_past_seal: PortDecode::decode(reader)?,
				removes_past_seal: PortDecode::decode(reader)?,
				rows_in_sealed_windows: PortDecode::decode(reader)?,
				changes_past_immutable: PortDecode::decode(reader)?,
				refused_session_rows: PortDecode::decode(reader)?,
				removes_of_forgotten_distinct: PortDecode::decode(reader)?,
			},
		})
	}
}

impl PortEncode for StateMemory {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.entries.as_u64().encode(writer)?;
		self.bytes.as_bytes().encode(writer)
	}
}

impl PortDecode<'_> for StateMemory {
	const BYTES_MIN: usize = 16;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(StateMemory {
			entries: Count::new(reader.u64()?),
			bytes: ByteSize::from_bytes(reader.u64()?),
		})
	}
}
