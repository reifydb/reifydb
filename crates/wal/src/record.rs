// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::wal::{CommitRecord, RecordError, SingleRecord, WalRecord};

use crate::{body::Body, error::WalError};

impl From<RecordError> for WalError {
	fn from(error: RecordError) -> Self {
		WalError::Body(error.reason)
	}
}

impl Body for CommitRecord {
	fn kind(&self) -> u32 {
		self.record_kind()
	}

	fn encode(&self, out: &mut Vec<u8>) {
		self.encode_record(out)
	}

	fn decode(kind: u32, bytes: &[u8]) -> Result<Self, WalError> {
		Ok(Self::decode_record(kind, bytes)?)
	}
}

impl Body for SingleRecord {
	fn kind(&self) -> u32 {
		self.record_kind()
	}

	fn encode(&self, out: &mut Vec<u8>) {
		self.encode_record(out)
	}

	fn decode(kind: u32, bytes: &[u8]) -> Result<Self, WalError> {
		Ok(Self::decode_record(kind, bytes)?)
	}
}

impl Body for WalRecord {
	fn kind(&self) -> u32 {
		self.record_kind()
	}

	fn encode(&self, out: &mut Vec<u8>) {
		self.encode_record(out)
	}

	fn decode(kind: u32, bytes: &[u8]) -> Result<Self, WalError> {
		Ok(Self::decode_record(kind, bytes)?)
	}
}
