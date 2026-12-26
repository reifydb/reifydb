// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod codec;
mod column;

use std::collections::BTreeMap;

use column::{Column, Rows};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	key::sort_run::SortRun,
	state::row_ttl::{
		address::{BlockRow, RowAddress},
		block::codec::{Reader, corrupt},
	},
};

pub const BLOCK_BYTES: usize = 128;

pub const BLOCK_ROWS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Address {
	Row,
	Series(Column<u64>),
	Sorted(Vec<SortRun>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
	bucket: DateTime,
	rows: Rows,
	due_offsets: Column<u32>,
	partitions: Option<Column<Partition>>,
	address: Address,
}

impl Block {
	pub fn of(bucket: DateTime, row: BlockRow) -> Self {
		Self {
			bucket,
			rows: Rows::Range {
				first: row.row,
				len: 1,
			},
			due_offsets: Column::Same(offset(bucket, row.due)),
			partitions: row.partition.map(Column::Same),
			address: match row.address {
				RowAddress::Row => Address::Row,
				RowAddress::Series(key) => Address::Series(Column::Same(key)),
				RowAddress::Sorted(run) => Address::Sorted(vec![run]),
			},
		}
	}

	pub fn put(&mut self, row: BlockRow) -> Option<Partition> {
		let len = self.len();
		let due = offset(self.bucket, row.due);
		match self.rows.find(row.row) {
			Ok(index) => {
				self.due_offsets.set(index, len, due);
				match (&mut self.address, row.address) {
					(Address::Row, RowAddress::Row) => {}
					(Address::Series(keys), RowAddress::Series(key)) => {
						keys.set(index, len, key);
					}
					(Address::Sorted(runs), RowAddress::Sorted(run)) => runs[index] = run,
					(held, row) => panic!("a row ttl block of {held:?} cannot hold {row:?}"),
				}
				match (&mut self.partitions, row.partition) {
					(None, None) => None,
					(Some(held), Some(partition)) => {
						let old = held.set(index, len, partition);
						(old != *held.get(index)).then_some(old)
					}
					_ => panic!("a row ttl block cannot mix rows with and without a partition"),
				}
			}
			Err(index) => {
				self.rows.insert(index, row.row);
				self.due_offsets.insert(index, len, due);
				match (&mut self.address, row.address) {
					(Address::Row, RowAddress::Row) => {}
					(Address::Series(keys), RowAddress::Series(key)) => {
						keys.insert(index, len, key)
					}
					(Address::Sorted(runs), RowAddress::Sorted(run)) => runs.insert(index, run),
					(held, row) => panic!("a row ttl block of {held:?} cannot hold {row:?}"),
				}
				match (&mut self.partitions, row.partition) {
					(None, None) => {}
					(Some(held), Some(partition)) => held.insert(index, len, partition),
					_ => panic!("a row ttl block cannot mix rows with and without a partition"),
				}
				None
			}
		}
	}

	pub fn split(mut self) -> (Block, Option<Block>) {
		let len = self.len();
		if len < 2 || (len <= BLOCK_ROWS && self.encoded_len() <= BLOCK_BYTES) {
			return (self, None);
		}
		let at = len / 2;
		let right = Block {
			bucket: self.bucket,
			rows: self.rows.split_off(at),
			due_offsets: self.due_offsets.split_off(at),
			partitions: self.partitions.as_mut().map(|partitions| partitions.split_off(at)),
			address: match &mut self.address {
				Address::Row => Address::Row,
				Address::Series(keys) => Address::Series(keys.split_off(at)),
				Address::Sorted(runs) => Address::Sorted(runs.split_off(at)),
			},
		};
		(self, Some(right))
	}

	pub fn cut(self, line: DateTime) -> (Vec<BlockRow>, Option<Block>) {
		let bucket = self.bucket;
		let (due, kept): (Vec<BlockRow>, Vec<BlockRow>) =
			self.into_rows().into_iter().partition(|row| row.due <= line);
		let mut kept = kept.into_iter();
		let rest = kept.next().map(|first| {
			let mut block = Block::of(bucket, first);
			for row in kept {
				block.put(row);
			}
			block
		});
		(due, rest)
	}

	pub fn is_full(&self) -> bool {
		self.len() >= BLOCK_ROWS || self.encoded_len() >= BLOCK_BYTES
	}

	pub fn len(&self) -> usize {
		self.rows.len()
	}

	pub fn first_row(&self) -> RowNumber {
		self.rows.get(0)
	}

	pub fn last_row(&self) -> RowNumber {
		self.rows.get(self.len() - 1)
	}

	pub fn earliest_due(&self) -> DateTime {
		let earliest = match &self.due_offsets {
			Column::Same(offset) => *offset,
			Column::Each(offsets) => {
				offsets.iter().copied().min().expect("a row ttl block holds at least one row")
			}
		};
		due_at(self.bucket, earliest)
	}

	pub fn into_rows(self) -> Vec<BlockRow> {
		(0..self.len())
			.map(|index| BlockRow {
				row: self.rows.get(index),
				due: due_at(self.bucket, *self.due_offsets.get(index)),
				partition: self.partitions.as_ref().map(|partitions| partitions.get(index).clone()),
				address: match &self.address {
					Address::Row => RowAddress::Row,
					Address::Series(keys) => RowAddress::Series(*keys.get(index)),
					Address::Sorted(runs) => RowAddress::Sorted(runs[index].clone()),
				},
			})
			.collect()
	}

	pub fn encode(&self) -> EncodedPodRow {
		let mut body = Vec::new();
		self.write(&mut body);
		EncodedPodRow::new(&body)
	}

	pub fn decode(bucket: DateTime, payload: &EncodedPodRow) -> Result<Self, ValueError> {
		let mut reader = Reader::new(payload);
		let (len, flags) = reader.header()?;
		let partitions = reader.partitions(len, flags)?;
		let rows = reader.rows(len, flags)?;
		let due_offsets = reader.due_offsets(len, flags)?;
		let address = reader.address(len, flags)?;
		if !reader.body.is_empty() {
			return Err(corrupt("bytes are left after the last column"));
		}
		Ok(Self {
			bucket,
			rows,
			due_offsets,
			partitions,
			address,
		})
	}

	pub fn rows_in(payload: &EncodedPodRow) -> usize {
		let (len, _) = Reader::new(payload).header().unwrap_or_else(|e| panic!("counting the rows: {e:?}"));
		len
	}

	pub fn partitions_in(payload: &EncodedPodRow) -> Vec<(Partition, u32)> {
		let mut reader = Reader::new(payload);
		let partitions = reader
			.header()
			.and_then(|(len, flags)| Ok((len, reader.partitions(len, flags)?)))
			.unwrap_or_else(|e| panic!("counting the partitions: {e:?}"));
		match partitions {
			(_, None) => Vec::new(),
			(len, Some(Column::Same(partition))) => vec![(partition, len as u32)],
			(_, Some(Column::Each(partitions))) => {
				let mut counts = BTreeMap::new();
				for partition in partitions {
					*counts.entry(partition).or_insert(0) += 1;
				}
				counts.into_iter().collect()
			}
		}
	}
}

fn offset(bucket: DateTime, due: DateTime) -> u32 {
	u32::try_from(due.to_nanos().wrapping_sub(bucket.to_nanos()))
		.unwrap_or_else(|_| panic!("a row due at {due:?} is outside the second {bucket:?} of its block"))
}

fn due_at(bucket: DateTime, offset: u32) -> DateTime {
	DateTime::from_nanos(bucket.to_nanos().wrapping_add(i64::from(offset)))
}

#[cfg(test)]
mod tests;
