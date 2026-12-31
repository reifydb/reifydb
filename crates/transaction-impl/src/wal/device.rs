// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, LogOffset, LogVersion, record::Record};
use reifydb_value::byte_size::ByteSize;
use reifydb_wal::{
	device::{Append, Device, Flush, Mark, ReadFrom, Reclaim, RecordCursor, Roll},
	error::WalError,
};

use crate::wal::{CommitCursor, CommitDevice};

impl CommitDevice {
	pub(crate) fn record_limit(&self) -> Result<ByteSize, WalError> {
		match self {
			CommitDevice::Log(log) => Ok(log.meta().segment_bytes),
			CommitDevice::Nop(_, limit) => Ok(*limit),
		}
	}
}

impl RecordCursor for CommitCursor<'_> {
	fn next_batch(&mut self, max: usize) -> Result<Vec<Record>, WalError> {
		match self {
			CommitCursor::Log(cursor) => RecordCursor::next_batch(cursor, max),
			CommitCursor::Nop(cursor) => cursor.next_batch(max),
		}
	}
}

impl Device for CommitDevice {}

impl Append for CommitDevice {
	fn append(&self, record: &Record) -> Result<LogOffset, WalError> {
		match self {
			CommitDevice::Log(log) => Append::append(log, record),
			CommitDevice::Nop(nop, _) => nop.append(record),
		}
	}

	fn head(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			CommitDevice::Log(log) => Append::head(log),
			CommitDevice::Nop(nop, _) => nop.head(),
		}
	}
}

impl Flush for CommitDevice {
	fn flush(&self) -> Result<(), WalError> {
		match self {
			CommitDevice::Log(log) => Flush::flush(log),
			CommitDevice::Nop(nop, _) => nop.flush(),
		}
	}

	fn durable(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			CommitDevice::Log(log) => Flush::durable(log),
			CommitDevice::Nop(nop, _) => nop.durable(),
		}
	}
}

impl Roll for CommitDevice {
	fn take_switched(&self) -> Result<bool, WalError> {
		match self {
			CommitDevice::Log(log) => Roll::take_switched(log),
			CommitDevice::Nop(nop, _) => nop.take_switched(),
		}
	}

	fn prepare(&self) -> Result<(), WalError> {
		match self {
			CommitDevice::Log(log) => Roll::prepare(log),
			CommitDevice::Nop(nop, _) => nop.prepare(),
		}
	}
}

impl ReadFrom for CommitDevice {
	type Cursor<'a>
		= CommitCursor<'a>
	where
		Self: 'a;

	fn read_from(&self, from: LogVersion) -> Result<CommitCursor<'_>, WalError> {
		match self {
			CommitDevice::Log(log) => ReadFrom::read_from(log, from).map(CommitCursor::Log),
			CommitDevice::Nop(nop, _) => nop.read_from(from).map(CommitCursor::Nop),
		}
	}
}

impl Reclaim for CommitDevice {
	fn start(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			CommitDevice::Log(log) => Reclaim::start(log),
			CommitDevice::Nop(nop, _) => nop.start(),
		}
	}

	fn committed(&self) -> Result<LogIndex, WalError> {
		match self {
			CommitDevice::Log(log) => Reclaim::committed(log),
			CommitDevice::Nop(nop, _) => nop.committed(),
		}
	}

	fn drop_below(&self, index: LogIndex) -> Result<(), WalError> {
		match self {
			CommitDevice::Log(log) => Reclaim::drop_below(log, index),
			CommitDevice::Nop(nop, _) => nop.drop_below(index),
		}
	}

	fn bytes(&self) -> Result<ByteSize, WalError> {
		match self {
			CommitDevice::Log(log) => Reclaim::bytes(log),
			CommitDevice::Nop(nop, _) => nop.bytes(),
		}
	}
}

impl Mark for CommitDevice {
	fn register(&self, id: &str) -> Result<(), WalError> {
		match self {
			CommitDevice::Log(log) => Mark::register(log, id),
			CommitDevice::Nop(nop, _) => nop.register(id),
		}
	}

	fn record(&self, id: &str, version: LogVersion) -> Result<(), WalError> {
		match self {
			CommitDevice::Log(log) => Mark::record(log, id, version),
			CommitDevice::Nop(nop, _) => nop.record(id, version),
		}
	}

	fn readers(&self) -> Result<Vec<(String, LogVersion)>, WalError> {
		match self {
			CommitDevice::Log(log) => Mark::readers(log),
			CommitDevice::Nop(nop, _) => nop.readers(),
		}
	}
}
