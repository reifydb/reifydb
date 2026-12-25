// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::error::FlowAsyncError;

const STATE: &str = "RowTtlBatch";

const ROW_BYTES: usize = 16;

const WORD: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Batch {
	rows: Vec<(RowNumber, DateTime, EncodedKey)>,
}

impl Batch {
	pub(crate) fn new(mut rows: Vec<(RowNumber, DateTime, EncodedKey)>) -> Self {
		rows.sort_by_key(|(row, ..)| *row);
		rows.dedup_by(|later, kept| {
			let repeated = later.0 == kept.0;
			if repeated {
				mem::swap(later, kept);
			}
			repeated
		});
		Self {
			rows,
		}
	}

	pub(crate) fn merge(&mut self, newer: Batch) {
		let mut rows = mem::take(&mut self.rows);
		rows.extend(newer.rows);
		*self = Batch::new(rows);
	}

	pub(crate) fn split(self, cap: usize) -> Vec<Batch> {
		if self.rows.len() <= cap {
			return vec![self];
		}
		self.rows
			.chunks(cap)
			.map(|part| Batch {
				rows: part.to_vec(),
			})
			.collect()
	}

	pub(crate) fn cut(self, line: DateTime) -> (Vec<(RowNumber, EncodedKey)>, Option<Batch>) {
		let mut due = Vec::new();
		let mut kept = Vec::new();
		for (row, at, key) in self.rows {
			if at <= line {
				due.push((row, key));
			} else {
				kept.push((row, at, key));
			}
		}
		let kept = (!kept.is_empty()).then_some(Batch {
			rows: kept,
		});
		(due, kept)
	}

	pub(crate) fn first_row(&self) -> RowNumber {
		self.rows.first().map(|(row, ..)| *row).expect("a row ttl batch is never empty")
	}

	pub(crate) fn earliest_due(&self) -> DateTime {
		self.rows.iter().map(|(_, due, _)| *due).min().expect("a row ttl batch is never empty")
	}

	pub(crate) fn into_rows(self) -> Vec<(RowNumber, DateTime, EncodedKey)> {
		self.rows
	}

	pub(crate) fn encode(&self, bucket: DateTime) -> EncodedPodRow {
		let mut body = Vec::with_capacity(self.rows.len() * ROW_BYTES);
		write_varint(&mut body, self.rows.len() as u64);
		let mut previous_row = 0u64;
		let mut previous_key: &[u8] = &[];
		for (row, due, key) in &self.rows {
			let key = key.as_slice();
			let shared = shared_len(previous_key, key);
			write_varint(&mut body, row.0 - previous_row);
			write_varint(&mut body, due.to_nanos().wrapping_sub(bucket.to_nanos()) as u64);
			write_varint(&mut body, shared as u64);
			write_varint(&mut body, (key.len() - shared) as u64);
			body.extend_from_slice(&key[shared..]);
			previous_row = row.0;
			previous_key = key;
		}
		EncodedPodRow::new(&body)
	}

	pub(crate) fn decode(row: &EncodedPodRow, bucket: DateTime) -> Result<Self, ValueError> {
		let mut reader = Reader {
			body: row.body(),
			at: 0,
		};
		let count = reader.varint()?;
		let mut rows = Vec::new();
		let mut previous_row = 0u64;
		let mut previous_key: Vec<u8> = Vec::new();
		for _ in 0..count {
			let delta = reader.varint()?;
			let offset = reader.varint()?;
			let shared =
				usize::try_from(reader.varint()?).map_err(|_| corrupt("shared prefix overflows"))?;
			let rest = usize::try_from(reader.varint()?).map_err(|_| corrupt("key tail overflows"))?;
			if shared > previous_key.len() {
				return Err(corrupt("shared prefix is longer than the previous key"));
			}
			let row = previous_row.checked_add(delta).ok_or_else(|| corrupt("row number overflows"))?;
			let due = DateTime::from_nanos(bucket.to_nanos().wrapping_add(offset as i64));
			let mut key = previous_key[..shared].to_vec();
			key.extend_from_slice(reader.take(rest)?);
			rows.push((RowNumber(row), due, EncodedKey::new(key.clone())));
			previous_row = row;
			previous_key = key;
		}
		if reader.at != reader.body.len() {
			return Err(corrupt("trailing bytes after the last row"));
		}
		Ok(Self {
			rows,
		})
	}
}

struct Reader<'a> {
	body: &'a [u8],
	at: usize,
}

impl<'a> Reader<'a> {
	fn varint(&mut self) -> Result<u64, ValueError> {
		let mut value = 0u64;
		for shift in (0..64).step_by(7) {
			let byte = *self.body.get(self.at).ok_or_else(|| corrupt("cut short inside a number"))?;
			self.at += 1;
			value |= u64::from(byte & 0x7f) << shift;
			if byte & 0x80 == 0 {
				return Ok(value);
			}
		}
		Err(corrupt("number longer than ten bytes"))
	}

	fn take(&mut self, len: usize) -> Result<&'a [u8], ValueError> {
		let end =
			self.at.checked_add(len)
				.filter(|end| *end <= self.body.len())
				.ok_or_else(|| corrupt("cut short inside a key"))?;
		let bytes = &self.body[self.at..end];
		self.at = end;
		Ok(bytes)
	}
}

fn shared_len(left: &[u8], right: &[u8]) -> usize {
	let words = left.chunks_exact(WORD).zip(right.chunks_exact(WORD)).take_while(|(a, b)| a == b).count() * WORD;
	words + left[words..].iter().zip(&right[words..]).take_while(|(a, b)| a == b).count()
}

fn write_varint(body: &mut Vec<u8>, mut value: u64) {
	while value >= 0x80 {
		body.push((value as u8) | 0x80);
		value >>= 7;
	}
	body.push(value as u8);
}

fn corrupt(cause: &str) -> ValueError {
	ValueError::from(FlowAsyncError::Decode {
		state: STATE,
		cause: cause.to_string(),
	})
}

#[cfg(test)]
mod tests;
