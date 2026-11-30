// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use reifydb_value::{
	encoding::LeBytes,
	util::cowvec::CowVec,
	value::{datetime::DateTime, row_number::RowNumber},
};
use serde::{Deserialize, Serialize};

use crate::row::shape::fingerprint::RowShapeFingerprint;

const FINGERPRINT_SIZE: usize = 8;
const CREATED_AT_OFFSET: usize = FINGERPRINT_SIZE;
const UPDATED_AT_OFFSET: usize = CREATED_AT_OFFSET + DateTime::ENCODED_SIZE;
const TIME_OFFSET: usize = UPDATED_AT_OFFSET + DateTime::ENCODED_SIZE;
const FLAGS_OFFSET: usize = TIME_OFFSET + DateTime::ENCODED_SIZE;

pub const SHAPE_HEADER_SIZE: usize = FLAGS_OFFSET + 1;

pub const CATALOG_HEADER_SIZE: usize = FINGERPRINT_SIZE;

const NOT_BEFORE_OFFSET: usize = SHAPE_HEADER_SIZE;

pub const QUEUE_HEADER_SIZE: usize = NOT_BEFORE_OFFSET + DateTime::ENCODED_SIZE;

const OUTCOME_OFFSET: usize = SHAPE_HEADER_SIZE;
const LOST_OFFSET: usize = OUTCOME_OFFSET + 1;
const FINISHED_AT_OFFSET: usize = LOST_OFFSET + 1;

pub const QUEUE_ATTEMPT_HEADER_SIZE: usize = FINISHED_AT_OFFSET + DateTime::ENCODED_SIZE;

const DEDUPLICATION_ROW_NUMBER_OFFSET: usize = SHAPE_HEADER_SIZE;
const EXPIRES_AT_OFFSET: usize = DEDUPLICATION_ROW_NUMBER_OFFSET + RowNumber::ENCODED_SIZE;

pub const QUEUE_DEDUPLICATION_HEADER_SIZE: usize = EXPIRES_AT_OFFSET + DateTime::ENCODED_SIZE;

const SEQUENCE_OFFSET: usize = SHAPE_HEADER_SIZE;

pub const RINGBUFFER_HEADER_SIZE: usize = SEQUENCE_OFFSET + 8;

const HAS_TIME: u8 = 1 << 0;

const HAS_NOT_BEFORE: u8 = 1 << 1;

pub type EncodedBytesIter = Box<dyn EncodedBytesIterator>;

pub trait EncodedBytesIterator: Iterator<Item = EncodedBytes> {}

impl<I: Iterator<Item = EncodedBytes>> EncodedBytesIterator for I {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EncodedBytes(pub CowVec<u8>);

impl AsRef<[u8]> for EncodedBytes {
	fn as_ref(&self) -> &[u8] {
		&self.0
	}
}

impl Deref for EncodedBytes {
	type Target = CowVec<u8>;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedRowBuilder(Vec<u8>);

impl EncodedRowBuilder {
	pub(crate) fn zeroed(size: usize) -> Self {
		Self(vec![0u8; size])
	}

	pub(crate) fn freeze(self) -> EncodedBytes {
		EncodedBytes(CowVec::new(self.0))
	}
}

impl internal::Internal for EncodedRowBuilder {
	fn buffer(&self) -> &Vec<u8> {
		&self.0
	}

	fn buffer_mut(&mut self) -> &mut Vec<u8> {
		&mut self.0
	}

	fn take_buffer(self) -> Vec<u8> {
		self.0
	}
}

pub(crate) mod internal {
	use std::ops::Range;

	pub trait Internal {
		fn buffer(&self) -> &Vec<u8>;

		fn buffer_mut(&mut self) -> &mut Vec<u8>;

		fn take_buffer(self) -> Vec<u8>
		where
			Self: Sized;

		#[inline]
		fn set_valid_at(&mut self, header_size: usize, index: usize, valid: bool) {
			let byte = header_size + index / 8;
			let bit = index % 8;
			let buffer = self.buffer_mut();
			if valid {
				buffer[byte] |= 1 << bit;
			} else {
				buffer[byte] &= !(1 << bit);
			}
		}

		#[inline]
		fn splice(&mut self, range: Range<usize>, data: impl IntoIterator<Item = u8>) {
			self.buffer_mut().splice(range, data);
		}
	}
}

pub trait RowBuilder: internal::Internal {
	fn as_slice(&self) -> &[u8];

	fn as_mut_slice(&mut self) -> &mut [u8];

	fn len(&self) -> usize;

	fn is_empty(&self) -> bool;

	fn extend_from_slice(&mut self, bytes: &[u8]);

	fn freeze_bytes(self) -> EncodedBytes
	where
		Self: Sized;
}

impl<T: internal::Internal> RowBuilder for T {
	#[inline]
	fn as_slice(&self) -> &[u8] {
		self.buffer()
	}

	#[inline]
	fn as_mut_slice(&mut self) -> &mut [u8] {
		self.buffer_mut()
	}

	#[inline]
	fn len(&self) -> usize {
		self.buffer().len()
	}

	#[inline]
	fn is_empty(&self) -> bool {
		self.buffer().is_empty()
	}

	#[inline]
	fn extend_from_slice(&mut self, bytes: &[u8]) {
		self.buffer_mut().extend_from_slice(bytes);
	}

	#[inline]
	fn freeze_bytes(self) -> EncodedBytes {
		EncodedBytes(CowVec::new(self.take_buffer()))
	}
}

pub trait SourceRowBuilder: RowBuilder + Sized {
	fn set_timestamps(&mut self, created_at: DateTime, updated_at: DateTime);

	fn set_time(&mut self, time: DateTime);
}

impl Deref for EncodedRowBuilder {
	type Target = [u8];

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

#[inline]
pub fn write_fingerprint(buf: &mut [u8], fingerprint: RowShapeFingerprint) {
	buf[0..FINGERPRINT_SIZE].copy_from_slice(&fingerprint.to_le_bytes());
}

#[inline]
pub fn write_timestamps(buf: &mut [u8], created_at: DateTime, updated_at: DateTime) {
	buf[CREATED_AT_OFFSET..CREATED_AT_OFFSET + DateTime::ENCODED_SIZE].copy_from_slice(&created_at.to_le_bytes());
	buf[UPDATED_AT_OFFSET..UPDATED_AT_OFFSET + DateTime::ENCODED_SIZE].copy_from_slice(&updated_at.to_le_bytes());
}

#[inline]
pub fn write_storage_time(buf: &mut [u8], time: DateTime) {
	buf[TIME_OFFSET..TIME_OFFSET + DateTime::ENCODED_SIZE].copy_from_slice(&time.to_le_bytes());
	buf[FLAGS_OFFSET] |= HAS_TIME;
}

#[inline]
pub fn write_sequence(buf: &mut [u8], sequence: u64) {
	buf[SEQUENCE_OFFSET..SEQUENCE_OFFSET + 8].copy_from_slice(&sequence.to_le_bytes());
}

#[inline]
pub fn read_sequence(buf: &[u8]) -> u64 {
	u64::from_le_bytes(buf[SEQUENCE_OFFSET..SEQUENCE_OFFSET + 8].try_into().unwrap())
}

#[inline]
pub fn write_not_before(buf: &mut [u8], not_before: DateTime) {
	buf[NOT_BEFORE_OFFSET..NOT_BEFORE_OFFSET + DateTime::ENCODED_SIZE].copy_from_slice(&not_before.to_le_bytes());
	buf[FLAGS_OFFSET] |= HAS_NOT_BEFORE;
}

#[inline]
pub fn write_outcome(buf: &mut [u8], outcome: u8) {
	buf[OUTCOME_OFFSET] = outcome;
}

#[inline]
pub fn write_lost(buf: &mut [u8], lost: bool) {
	buf[LOST_OFFSET] = lost as u8;
}

#[inline]
pub fn write_finished_at(buf: &mut [u8], finished_at: DateTime) {
	buf[FINISHED_AT_OFFSET..FINISHED_AT_OFFSET + DateTime::ENCODED_SIZE]
		.copy_from_slice(&finished_at.to_le_bytes());
}

#[inline]
pub fn write_deduplication_row_number(buf: &mut [u8], row_number: RowNumber) {
	buf[DEDUPLICATION_ROW_NUMBER_OFFSET..DEDUPLICATION_ROW_NUMBER_OFFSET + RowNumber::ENCODED_SIZE]
		.copy_from_slice(&row_number.to_le_bytes());
}

#[inline]
pub fn write_expires_at(buf: &mut [u8], expires_at: DateTime) {
	buf[EXPIRES_AT_OFFSET..EXPIRES_AT_OFFSET + DateTime::ENCODED_SIZE].copy_from_slice(&expires_at.to_le_bytes());
}

#[inline]
pub fn read_deduplication_row_number(buf: &[u8]) -> RowNumber {
	RowNumber::read_le(&buf[DEDUPLICATION_ROW_NUMBER_OFFSET..])
}

#[inline]
pub fn read_outcome(buf: &[u8]) -> u8 {
	buf[OUTCOME_OFFSET]
}

#[inline]
pub fn read_lost(buf: &[u8]) -> bool {
	buf[LOST_OFFSET] != 0
}

#[inline]
pub fn read_defined_at(buf: &[u8], header_size: usize, index: usize) -> bool {
	let byte = header_size + index / 8;
	let bit = index % 8;
	(buf[byte] & (1 << bit)) != 0
}

#[inline]
pub fn read_fingerprint(buf: &[u8]) -> RowShapeFingerprint {
	let bytes: [u8; FINGERPRINT_SIZE] = buf[0..FINGERPRINT_SIZE].try_into().unwrap();
	RowShapeFingerprint::from_le_bytes(bytes)
}

#[inline]
fn read_stamp(buf: &[u8], offset: usize) -> DateTime {
	DateTime::from_le_bytes(buf[offset..offset + DateTime::ENCODED_SIZE].try_into().unwrap())
}

#[inline]
fn read_time(buf: &[u8]) -> Option<DateTime> {
	(buf[FLAGS_OFFSET] & HAS_TIME != 0).then(|| read_stamp(buf, TIME_OFFSET))
}

#[inline]
pub fn read_storage_time(buf: &[u8]) -> Option<DateTime> {
	read_time(buf)
}

#[inline]
pub fn read_created_at(buf: &[u8]) -> DateTime {
	read_stamp(buf, CREATED_AT_OFFSET)
}

#[inline]
pub fn read_updated_at(buf: &[u8]) -> DateTime {
	read_stamp(buf, UPDATED_AT_OFFSET)
}

#[inline]
pub fn read_not_before(buf: &[u8]) -> Option<DateTime> {
	(buf[FLAGS_OFFSET] & HAS_NOT_BEFORE != 0).then(|| read_stamp(buf, NOT_BEFORE_OFFSET))
}

#[inline]
pub fn read_finished_at(buf: &[u8]) -> DateTime {
	read_stamp(buf, FINISHED_AT_OFFSET)
}

#[inline]
pub fn read_expires_at(buf: &[u8]) -> DateTime {
	read_stamp(buf, EXPIRES_AT_OFFSET)
}

impl EncodedBytes {
	pub(crate) fn thaw(self) -> EncodedRowBuilder {
		EncodedRowBuilder(self.0.into_inner())
	}
}

impl EncodedBytes {
	pub fn make_mut(&mut self) -> &mut [u8] {
		self.0.make_mut()
	}
}

#[cfg(test)]
mod tests;
