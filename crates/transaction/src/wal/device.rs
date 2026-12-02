// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, LogOffset, LogVersion, record::Record};
use reifydb_value::byte_size::ByteSize;
use reifydb_wal::{
	device::{Append, Device, Flush, Mark, ReadFrom, Reclaim, RecordCursor},
	error::WalError,
};

use crate::wal::{CommitCursor, CommitDevice};

impl CommitDevice {
	pub(crate) fn record_limit(&self) -> Result<ByteSize, WalError> {
		match self {
			Self::Log(log) => Ok(log.segment_bytes(0)?),
			Self::Nop(_, limit) => Ok(*limit),
		}
	}
}

impl RecordCursor for CommitCursor<'_> {
	fn next_batch(&mut self, max: usize) -> Result<Vec<Record>, WalError> {
		match self {
			Self::Log(cursor) => RecordCursor::next_batch(cursor, max),
			Self::Nop(cursor) => cursor.next_batch(max),
		}
	}
}

impl Device for CommitDevice {}

impl Append for CommitDevice {
	fn append(&self, record: &Record) -> Result<LogOffset, WalError> {
		match self {
			Self::Log(log) => Append::append(log, record),
			Self::Nop(nop, _) => nop.append(record),
		}
	}

	fn head(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			Self::Log(log) => Append::head(log),
			Self::Nop(nop, _) => nop.head(),
		}
	}
}

impl Flush for CommitDevice {
	fn flush(&self) -> Result<(), WalError> {
		match self {
			Self::Log(log) => Flush::flush(log),
			Self::Nop(nop, _) => nop.flush(),
		}
	}

	fn durable(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			Self::Log(log) => Flush::durable(log),
			Self::Nop(nop, _) => nop.durable(),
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
			Self::Log(log) => ReadFrom::read_from(log, from).map(CommitCursor::Log),
			Self::Nop(nop, _) => nop.read_from(from).map(CommitCursor::Nop),
		}
	}
}

impl Reclaim for CommitDevice {
	fn start(&self) -> Result<Option<LogVersion>, WalError> {
		match self {
			Self::Log(log) => Reclaim::start(log),
			Self::Nop(nop, _) => nop.start(),
		}
	}

	fn committed(&self) -> Result<LogIndex, WalError> {
		match self {
			Self::Log(log) => Reclaim::committed(log),
			Self::Nop(nop, _) => nop.committed(),
		}
	}

	fn drop_below(&self, index: LogIndex) -> Result<(), WalError> {
		match self {
			Self::Log(log) => Reclaim::drop_below(log, index),
			Self::Nop(nop, _) => nop.drop_below(index),
		}
	}

	fn bytes(&self) -> Result<ByteSize, WalError> {
		match self {
			Self::Log(log) => Reclaim::bytes(log),
			Self::Nop(nop, _) => nop.bytes(),
		}
	}
}

impl Mark for CommitDevice {
	fn register(&self, id: &str) -> Result<(), WalError> {
		match self {
			Self::Log(log) => Mark::register(log, id),
			Self::Nop(nop, _) => nop.register(id),
		}
	}

	fn record(&self, id: &str, version: LogVersion) -> Result<(), WalError> {
		match self {
			Self::Log(log) => Mark::record(log, id, version),
			Self::Nop(nop, _) => nop.record(id, version),
		}
	}

	fn readers(&self) -> Result<Vec<(String, LogVersion)>, WalError> {
		match self {
			Self::Log(log) => Mark::readers(log),
			Self::Nop(nop, _) => nop.readers(),
		}
	}
}
