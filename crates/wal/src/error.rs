// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	fmt::{self, Display, Formatter},
};

use reifydb_core::wal::lsn::Lsn;
use reifydb_store_log::error::StoreLogError;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalError {
	Log(StoreLogError),
	Decode {
		lsn: Lsn,
		kind: u32,
		reason: String,
	},
	FloorHeld(String),
	FloorAhead {
		floor: String,
		requested: Lsn,
		durable: Option<Lsn>,
	},
	Partitions {
		found: u32,
	},
	Purged {
		requested: Lsn,
		oldest: Lsn,
	},
	NonPositiveInterval(Duration),
	Body(String),
	SegmentBytes {
		configured: ByteSize,
		found: ByteSize,
	},
	SegmentTooSmall {
		segment_bytes: ByteSize,
		header: usize,
	},
}

impl From<StoreLogError> for WalError {
	fn from(error: StoreLogError) -> Self {
		WalError::Log(error)
	}
}

impl Display for WalError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			WalError::Log(error) => write!(f, "{error}"),
			WalError::Decode {
				lsn,
				kind,
				reason,
			} => write!(f, "record {} of kind {kind} failed to decode: {reason}", lsn.as_u64()),
			WalError::FloorHeld(name) => write!(f, "the log floor {name} is already held"),
			WalError::FloorAhead {
				floor,
				requested,
				durable,
			} => write!(
				f,
				"the log floor {floor} cannot move to {}, past the durable lsn {:?}",
				requested.as_u64(),
				durable.map(Lsn::as_u64)
			),
			WalError::Partitions {
				found,
			} => write!(f, "the wal needs exactly one partition scan, found {found}"),
			WalError::Purged {
				requested,
				oldest,
			} => write!(
				f,
				"a replay from {} is below the oldest record the log still keeps, {}",
				requested.as_u64(),
				oldest.as_u64()
			),
			WalError::NonPositiveInterval(interval) => {
				write!(f, "the wal sync interval must be greater than zero, found {interval}")
			}
			WalError::Body(reason) => write!(f, "{reason}"),
			WalError::SegmentBytes {
				configured,
				found,
			} => write!(
				f,
				"the log was created with {found} segments, the wal config asks for {configured}"
			),
			WalError::SegmentTooSmall {
				segment_bytes,
				header,
			} => write!(
				f,
				"a wal segment of {segment_bytes} cannot hold one record header of {header} bytes"
			),
		}
	}
}

impl Error for WalError {}
