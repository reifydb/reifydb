// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	error::{DecodeError, EncodeError},
	reader::Reader,
	writer::Writer,
};
use reifydb_model::state::timer::{ScannedCell, TimerKind, TimerMove};
use reifydb_value::value::datetime::DateTime;

use crate::flow::{
	operator::timer::Timer,
	port::{
		codec::{PortDecode, PortEncode, PortLayout, unknown_tag},
		hash::fnv,
	},
};

impl PortLayout for DateTime {
	const LAYOUT: u64 = fnv("DateTime");
}

impl PortEncode for DateTime {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.bytes(&self.to_nanos().to_le_bytes());
		Ok(())
	}
}

impl PortDecode<'_> for DateTime {
	const BYTES_MIN: usize = 8;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		reader.i64().map(DateTime::from_nanos)
	}
}

impl PortLayout for TimerKind {
	const LAYOUT: u64 = fnv("TimerKind");
}

impl PortEncode for TimerKind {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		writer.u8(*self as u8);
		Ok(())
	}
}

impl PortDecode<'_> for TimerKind {
	const BYTES_MIN: usize = 1;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		let offset = reader.offset();
		let tag = reader.u8()?;
		TimerKind::from_u8(tag).ok_or_else(|| unknown_tag("timer kind", tag, offset))
	}
}

impl PortLayout for TimerMove {
	const LAYOUT: u64 = fnv("TimerMove");
}

impl PortEncode for TimerMove {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.key.encode(writer)?;
		self.before.encode(writer)?;
		self.after.encode(writer)
	}
}

impl PortDecode<'_> for TimerMove {
	const BYTES_MIN: usize = 6;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(TimerMove {
			key: PortDecode::decode(reader)?,
			before: PortDecode::decode(reader)?,
			after: PortDecode::decode(reader)?,
		})
	}
}

impl PortLayout for ScannedCell {
	const LAYOUT: u64 = fnv("ScannedCell");
}

impl PortEncode for ScannedCell {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.group.encode(writer)?;
		self.rows.encode(writer)
	}
}

impl PortDecode<'_> for ScannedCell {
	const BYTES_MIN: usize = 28;

	fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
		Ok(ScannedCell {
			group: PortDecode::decode(reader)?,
			rows: PortDecode::decode(reader)?,
		})
	}
}

impl PortLayout for Timer<'_> {
	const LAYOUT: u64 = fnv("Timer");
}

impl PortEncode for Timer<'_> {
	fn encode(&self, writer: &mut Writer<'_>) -> Result<(), EncodeError> {
		self.due.encode(writer)?;
		self.kind.encode(writer)?;
		self.key.encode(writer)
	}
}

impl<'wire> PortDecode<'wire> for Timer<'wire> {
	const BYTES_MIN: usize = 13;

	fn decode(reader: &mut Reader<'wire>) -> Result<Self, DecodeError> {
		Ok(Timer {
			due: PortDecode::decode(reader)?,
			kind: PortDecode::decode(reader)?,
			key: PortDecode::decode(reader)?,
		})
	}
}
