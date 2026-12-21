// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::LeBytes,
	error::{TypeError, ValueError},
	util::cowvec::CowVec,
	value::{datetime::DateTime, partition::Partition},
};
use thiserror::Error;

use crate::row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::number::OperatorShapeNumber};

pub const HAS_TIME: u8 = 1 << 0;

pub const HAS_SHAPE_NUMBER: u8 = 1 << 1;

pub const HAS_COMMIT_VERSION: u8 = 1 << 2;

pub const HAS_PARTITION: u8 = 1 << 3;

pub const ENVELOPE_FLAGS_SIZE: usize = 1;

pub const ENVELOPE_FIELD_SIZE: usize = DateTime::ENCODED_SIZE;

pub const ENVELOPE_SHAPE_NUMBER_SIZE: usize = size_of::<u32>();

pub const ENVELOPE_PARTITION_LEN_SIZE: usize = 2;

#[inline]
const fn slots_size(flags: u8) -> usize {
	let wide = (flags & !(HAS_PARTITION | HAS_SHAPE_NUMBER)).count_ones() as usize;
	let narrow = (flags & HAS_SHAPE_NUMBER).count_ones() as usize;
	ENVELOPE_FIELD_SIZE * wide + ENVELOPE_SHAPE_NUMBER_SIZE * narrow
}

#[inline]
const fn fixed_size(flags: u8) -> usize {
	ENVELOPE_FLAGS_SIZE + slots_size(flags)
}

#[inline]
fn header_size(bytes: &[u8]) -> Result<usize, EnvelopeError> {
	let len = bytes.len();
	if len < ENVELOPE_FLAGS_SIZE {
		return Err(EnvelopeError::Truncated {
			len,
			required: ENVELOPE_FLAGS_SIZE,
		});
	}
	let flags = bytes[0];
	let fixed = fixed_size(flags);
	if flags & HAS_PARTITION == 0 {
		return Ok(fixed);
	}
	let required = fixed + ENVELOPE_PARTITION_LEN_SIZE;
	if len < required {
		return Err(EnvelopeError::Truncated {
			len,
			required,
		});
	}
	Ok(required + u16::from_le_bytes([bytes[fixed], bytes[fixed + 1]]) as usize)
}

#[inline]
const fn field_offset(flags: u8, bit: u8) -> usize {
	ENVELOPE_FLAGS_SIZE + slots_size(flags & (bit - 1))
}

#[derive(Debug, Error, PartialEq)]
pub enum EnvelopeError {
	#[error("envelope row is {len} bytes, too short for the {required} byte header its flags declare")]
	Truncated {
		len: usize,
		required: usize,
	},
}

impl From<EnvelopeError> for ValueError {
	fn from(err: EnvelopeError) -> Self {
		TypeError::SerdeDeserialize {
			message: err.to_string(),
		}
		.into()
	}
}

#[repr(transparent)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope(EncodedBytes);

impl Envelope {
	pub fn try_view(row: &EncodedPodRow) -> Result<&Self, EnvelopeError> {
		let bytes = row.bytes();
		let len = bytes.len();
		let required = header_size(bytes)?;
		if len < required {
			return Err(EnvelopeError::Truncated {
				len,
				required,
			});
		}
		// SAFETY: Envelope is repr(transparent) over EncodedBytes, so the pointer cast preserves layout,
		// and the returned reference borrows the same allocation for the same lifetime.
		Ok(unsafe { &*(bytes as *const EncodedBytes as *const Self) })
	}

	#[inline]
	pub fn flags(&self) -> u8 {
		self.0[0]
	}

	#[inline]
	pub fn header_size(&self) -> usize {
		header_size(&self.0).expect("the envelope header is length-checked")
	}

	#[inline]
	pub fn time(&self) -> Option<DateTime> {
		self.field(HAS_TIME).map(DateTime::from_le_bytes)
	}

	#[inline]
	pub fn shape_number(&self) -> Option<OperatorShapeNumber> {
		self.field(HAS_SHAPE_NUMBER).map(|bytes| OperatorShapeNumber(u32::from_le_bytes(bytes)))
	}

	#[inline]
	pub fn commit_version(&self) -> Option<u64> {
		self.field(HAS_COMMIT_VERSION).map(u64::from_le_bytes)
	}

	#[inline]
	pub fn partition(&self) -> Option<Partition> {
		let flags = self.flags();
		if flags & HAS_PARTITION == 0 {
			return None;
		}
		let start = fixed_size(flags) + ENVELOPE_PARTITION_LEN_SIZE;
		Some(Partition::from_encoded(&self.0[start..self.header_size()]))
	}

	#[inline]
	pub fn body(&self) -> &[u8] {
		&self.0[self.header_size()..]
	}

	#[inline]
	fn field<const N: usize>(&self, bit: u8) -> Option<[u8; N]> {
		let flags = self.flags();
		if flags & bit == 0 {
			return None;
		}
		let offset = field_offset(flags, bit);
		Some(self.0[offset..offset + N].try_into().expect("the envelope header is length-checked"))
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnvelopeBuilder {
	time: Option<DateTime>,
	shape_number: Option<OperatorShapeNumber>,
	commit_version: Option<u64>,
	partition: Option<Partition>,
}

impl EnvelopeBuilder {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn time(mut self, time: DateTime) -> Self {
		self.time = Some(time);
		self
	}

	pub fn shape_number(mut self, shape_number: OperatorShapeNumber) -> Self {
		self.shape_number = Some(shape_number);
		self
	}

	pub fn commit_version(mut self, commit_version: u64) -> Self {
		self.commit_version = Some(commit_version);
		self
	}

	pub fn partition(mut self, partition: Partition) -> Self {
		self.partition = Some(partition);
		self
	}

	pub fn flags(&self) -> u8 {
		let mut flags = 0u8;
		if self.time.is_some() {
			flags |= HAS_TIME;
		}
		if self.shape_number.is_some() {
			flags |= HAS_SHAPE_NUMBER;
		}
		if self.commit_version.is_some() {
			flags |= HAS_COMMIT_VERSION;
		}
		if self.partition.is_some() {
			flags |= HAS_PARTITION;
		}
		flags
	}

	pub fn build(self, body: &[u8]) -> EncodedPodRow {
		let flags = self.flags();
		let partition_size = self
			.partition
			.as_ref()
			.map_or(0, |partition| ENVELOPE_PARTITION_LEN_SIZE + partition.as_bytes().len());
		let mut buffer = Vec::with_capacity(fixed_size(flags) + partition_size + body.len());
		buffer.push(flags);
		if let Some(time) = self.time {
			buffer.extend_from_slice(&time.to_le_bytes());
		}
		if let Some(shape_number) = self.shape_number {
			buffer.extend_from_slice(&shape_number.0.to_le_bytes());
		}
		if let Some(commit_version) = self.commit_version {
			buffer.extend_from_slice(&commit_version.to_le_bytes());
		}
		if let Some(partition) = self.partition {
			let bytes = partition.as_bytes();
			let len = u16::try_from(bytes.len()).expect("an encoded partition is at most 65535 bytes");
			buffer.extend_from_slice(&len.to_le_bytes());
			buffer.extend_from_slice(bytes);
		}
		buffer.extend_from_slice(body);
		EncodedPodRow::from(EncodedBytes(CowVec::new(buffer)))
	}
}
