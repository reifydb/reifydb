// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(target_arch = "wasm32"))]
use std::io::Read;

use reifydb_model::common::{CommitVersion, SourceVersion};
use reifydb_wal::error::WalError;
#[cfg(not(target_arch = "wasm32"))]
use zstd::{bulk::compress, stream::read::Decoder};

use crate::wal::CommitRecord;

#[cfg(not(target_arch = "wasm32"))]
const STAMP_BYTES: usize = 16;
#[cfg(not(target_arch = "wasm32"))]
const SIZE_BYTES: usize = 4;
#[cfg(not(target_arch = "wasm32"))]
const LEVEL: i32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedCommit {
	kind: u32,
	bytes: Vec<u8>,
}

impl EncodedCommit {
	pub const PACKED_KIND: u32 = 3;

	pub fn pack(plain: Vec<u8>) -> Self {
		#[cfg(not(target_arch = "wasm32"))]
		if let Some(bytes) = pack_smaller(&plain) {
			return Self {
				kind: Self::PACKED_KIND,
				bytes,
			};
		}
		Self {
			kind: CommitRecord::KIND,
			bytes: plain,
		}
	}

	pub fn stamp(&mut self, version: CommitVersion, source: SourceVersion) {
		CommitRecord::stamp(&mut self.bytes, version, source);
	}

	pub fn kind(&self) -> u32 {
		self.kind
	}

	pub fn as_bytes(&self) -> &[u8] {
		&self.bytes
	}

	pub fn into_bytes(self) -> Vec<u8> {
		self.bytes
	}

	#[cfg(target_arch = "wasm32")]
	pub(crate) fn unpack(_packed: &[u8]) -> Result<Vec<u8>, WalError> {
		Err(WalError::Body("packed commit record: this build cannot unpack it".to_string()))
	}

	#[cfg(not(target_arch = "wasm32"))]
	pub(crate) fn unpack(packed: &[u8]) -> Result<Vec<u8>, WalError> {
		let refuse = |reason: String| WalError::Body(format!("packed commit record: {reason}"));
		let (stamp, rest) = packed
			.split_at_checked(STAMP_BYTES)
			.ok_or_else(|| refuse(format!("{} bytes hold no version and source", packed.len())))?;
		let (size, body) = rest
			.split_first_chunk::<SIZE_BYTES>()
			.ok_or_else(|| refuse(format!("{} bytes hold no plain size", packed.len())))?;
		let size = u64::from(u32::from_le_bytes(*size));
		let mut plain = stamp.to_vec();
		let read = Decoder::with_buffer(body)
			.and_then(|decoder| decoder.take(size + 1).read_to_end(&mut plain))
			.map_err(|err| refuse(err.to_string()))?;
		if read as u64 != size {
			return Err(refuse(format!("unpacked to {read} or more bytes, but states {size}")));
		}
		Ok(plain)
	}
}

pub struct OpenCommit {
	head: EncodedCommit,
}

impl OpenCommit {
	pub fn pack(head: Vec<u8>) -> Self {
		Self {
			head: EncodedCommit::pack(head),
		}
	}

	pub fn close(self, tail: &[u8]) -> EncodedCommit {
		let mut closed = self.head;
		#[cfg(not(target_arch = "wasm32"))]
		if closed.kind == EncodedCommit::PACKED_KIND {
			append_packed(&mut closed.bytes, tail);
			return closed;
		}
		closed.bytes.extend_from_slice(tail);
		closed
	}
}

#[cfg(not(target_arch = "wasm32"))]
fn append_packed(packed: &mut Vec<u8>, tail: &[u8]) {
	let size: &mut [u8; SIZE_BYTES] =
		packed[STAMP_BYTES..].first_chunk_mut().expect("a packed commit states its plain size");
	let total = u32::try_from(tail.len())
		.ok()
		.and_then(|tail| u32::from_le_bytes(*size).checked_add(tail))
		.unwrap_or_else(|| panic!("commit record tail of {} bytes does not fit in u32", tail.len()));
	*size = total.to_le_bytes();
	let frame = compress(tail, LEVEL)
		.unwrap_or_else(|err| panic!("commit record tail of {} bytes failed to compress: {err}", tail.len()));
	packed.extend_from_slice(&frame);
}

#[cfg(not(target_arch = "wasm32"))]
fn pack_smaller(plain: &[u8]) -> Option<Vec<u8>> {
	let (stamp, body) = plain.split_at_checked(STAMP_BYTES)?;
	let size = u32::try_from(body.len())
		.unwrap_or_else(|_| panic!("commit record body of {} bytes does not fit in u32", body.len()));
	let packed = compress(body, LEVEL)
		.unwrap_or_else(|err| panic!("commit record of {size} bytes failed to compress: {err}"));
	if STAMP_BYTES + SIZE_BYTES + packed.len() >= plain.len() {
		return None;
	}
	let mut bytes = Vec::with_capacity(STAMP_BYTES + SIZE_BYTES + packed.len());
	bytes.extend_from_slice(stamp);
	bytes.extend_from_slice(&size.to_le_bytes());
	bytes.extend_from_slice(&packed);
	Some(bytes)
}
