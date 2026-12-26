// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::ByteSink, row::pod::EncodedPodRow};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use super::{Address, Block, Column, Rows};
use crate::{internal_error, key::sort_run::SortRun};

const ROWS_LISTED: u8 = 1;
const DUE_EACH: u8 = 1 << 1;
const PARTITION_SAME: u8 = 1 << 2;
const PARTITION_EACH: u8 = 1 << 3;
const SERIES_SAME: u8 = 1 << 4;
const SERIES_EACH: u8 = 1 << 5;
const SORTED: u8 = 1 << 6;

impl Block {
	pub(crate) fn encoded_len(&self) -> usize {
		let mut size = Size(0);
		self.write(&mut size);
		size.0
	}

	pub(crate) fn write<S: ByteSink>(&self, out: &mut S) {
		let rows = match &self.rows {
			Rows::Range {
				..
			} => 0,
			Rows::List(_) => ROWS_LISTED,
		};
		let due = match &self.due_offsets {
			Column::Same(_) => 0,
			Column::Each(_) => DUE_EACH,
		};
		let partitions = match &self.partitions {
			None => 0,
			Some(Column::Same(_)) => PARTITION_SAME,
			Some(Column::Each(_)) => PARTITION_EACH,
		};
		let address = match &self.address {
			Address::Row => 0,
			Address::Series(Column::Same(_)) => SERIES_SAME,
			Address::Series(Column::Each(_)) => SERIES_EACH,
			Address::Sorted(_) => SORTED,
		};
		write_varint(out, self.len() as u64);
		out.push(rows | due | partitions | address);
		match &self.partitions {
			None => {}
			Some(Column::Same(partition)) => write_bytes(out, partition.as_bytes()),
			Some(Column::Each(partitions)) => write_partitions(out, partitions),
		}
		write_varint(out, self.first_row().0);
		if let Rows::List(rows) = &self.rows {
			for pair in rows.windows(2) {
				write_varint(out, pair[1].0 - pair[0].0);
			}
		}
		match &self.due_offsets {
			Column::Same(offset) => write_varint(out, u64::from(*offset)),
			Column::Each(offsets) => {
				offsets.iter().for_each(|offset| write_varint(out, u64::from(*offset)))
			}
		}
		match &self.address {
			Address::Row => {}
			Address::Series(Column::Same(key)) => write_varint(out, *key),
			Address::Series(Column::Each(keys)) => {
				let mut previous = 0;
				for key in keys {
					write_varint(out, zigzag(key.wrapping_sub(previous)));
					previous = *key;
				}
			}
			Address::Sorted(runs) => {
				let mut previous: &[u8] = &[];
				for run in runs {
					let shared = shared_len(previous, run.as_slice());
					write_varint(out, shared as u64);
					write_bytes(out, &run.as_slice()[shared..]);
					previous = run.as_slice();
				}
			}
		}
	}
}

struct Size(usize);

impl ByteSink for Size {
	fn push(&mut self, _byte: u8) {
		self.0 += 1;
	}

	fn extend_from_slice(&mut self, slice: &[u8]) {
		self.0 += slice.len();
	}
}

pub(crate) struct Reader<'a> {
	pub(crate) body: &'a [u8],
}

impl<'a> Reader<'a> {
	pub(crate) fn new(payload: &'a EncodedPodRow) -> Self {
		Self {
			body: payload.body(),
		}
	}

	pub(crate) fn header(&mut self) -> Result<(usize, u8), ValueError> {
		let len = self.varint()?;
		if len == 0 || len > u64::from(u32::MAX) {
			return Err(corrupt("the row count is out of range"));
		}
		Ok((len as usize, self.take(1)?[0]))
	}

	pub(crate) fn partitions(&mut self, len: usize, flags: u8) -> Result<Option<Column<Partition>>, ValueError> {
		if flags & PARTITION_SAME != 0 {
			return Ok(Some(Column::Same(Partition::from_encoded(self.bytes()?))));
		}
		if flags & PARTITION_EACH == 0 {
			return Ok(None);
		}
		let mut whole = self.bytes()?.to_vec();
		let front = whole.len();
		let width = self.varint()?;
		let mut partitions = Vec::new();
		for _ in 0..len {
			let tail = match width.checked_sub(1) {
				Some(width) => self.take(width)?,
				None => self.bytes()?,
			};
			whole.truncate(front);
			whole.extend_from_slice(tail);
			partitions.push(Partition::from_encoded(&whole));
		}
		Ok(Some(Column::Each(partitions)))
	}

	pub(crate) fn rows(&mut self, len: usize, flags: u8) -> Result<Rows, ValueError> {
		let first = RowNumber(self.varint()?);
		if flags & ROWS_LISTED == 0 {
			first.0.checked_add(len as u64 - 1).ok_or_else(|| corrupt("the last row number overflows"))?;
			return Ok(Rows::Range {
				first,
				len: len as u32,
			});
		}
		let mut rows = vec![first];
		let mut last = first.0;
		for _ in 1..len {
			let step = self.varint()?;
			last = last
				.checked_add(step)
				.filter(|_| step > 0)
				.ok_or_else(|| corrupt("the row numbers do not ascend"))?;
			rows.push(RowNumber(last));
		}
		Ok(Rows::List(rows))
	}

	pub(crate) fn due_offsets(&mut self, len: usize, flags: u8) -> Result<Column<u32>, ValueError> {
		if flags & DUE_EACH == 0 {
			return Ok(Column::Same(self.offset()?));
		}
		Ok(Column::Each((0..len).map(|_| self.offset()).collect::<Result<_, _>>()?))
	}

	pub(crate) fn address(&mut self, len: usize, flags: u8) -> Result<Address, ValueError> {
		if flags & SERIES_SAME != 0 {
			return Ok(Address::Series(Column::Same(self.varint()?)));
		}
		if flags & SERIES_EACH != 0 {
			let mut key = 0u64;
			let mut keys = Vec::new();
			for _ in 0..len {
				key = key.wrapping_add(unzigzag(self.varint()?));
				keys.push(key);
			}
			return Ok(Address::Series(Column::Each(keys)));
		}
		if flags & SORTED == 0 {
			return Ok(Address::Row);
		}
		let mut runs: Vec<SortRun> = Vec::new();
		for _ in 0..len {
			let shared = self.varint()? as usize;
			let previous = runs.last().map_or(&[][..], |run| run.as_slice());
			let mut run = previous
				.get(..shared)
				.ok_or_else(|| corrupt("a sort run shares more bytes than the one before it has"))?
				.to_vec();
			run.extend_from_slice(self.bytes()?);
			runs.push(SortRun::new(run));
		}
		Ok(Address::Sorted(runs))
	}

	fn offset(&mut self) -> Result<u32, ValueError> {
		u32::try_from(self.varint()?).map_err(|_| corrupt("a due time is outside its second"))
	}

	fn bytes(&mut self) -> Result<&'a [u8], ValueError> {
		let len = self.varint()?;
		self.take(len)
	}

	fn varint(&mut self) -> Result<u64, ValueError> {
		let mut value = 0u64;
		for shift in (0..64).step_by(7) {
			let byte = self.take(1)?[0];
			value |= u64::from(byte & 0x7f) << shift;
			if byte & 0x80 == 0 {
				return Ok(value);
			}
		}
		Err(corrupt("a number is longer than ten bytes"))
	}

	fn take(&mut self, len: u64) -> Result<&'a [u8], ValueError> {
		let (taken, rest) = usize::try_from(len)
			.ok()
			.and_then(|len| self.body.split_at_checked(len))
			.ok_or_else(|| corrupt("the payload is cut short"))?;
		self.body = rest;
		Ok(taken)
	}
}

fn write_partitions<S: ByteSink>(out: &mut S, partitions: &[Partition]) {
	let first = partitions[0].as_bytes();
	let front = partitions[1..]
		.iter()
		.fold(first.len(), |front, partition| shared_len(&first[..front], partition.as_bytes()));
	let same_width = partitions.iter().all(|partition| partition.as_bytes().len() == first.len());
	write_bytes(out, &first[..front]);
	write_varint(
		out,
		if same_width {
			(first.len() - front) as u64 + 1
		} else {
			0
		},
	);
	for partition in partitions {
		let tail = &partition.as_bytes()[front..];
		if same_width {
			out.extend_from_slice(tail);
		} else {
			write_bytes(out, tail);
		}
	}
}

fn write_bytes<S: ByteSink>(out: &mut S, bytes: &[u8]) {
	write_varint(out, bytes.len() as u64);
	out.extend_from_slice(bytes);
}

fn write_varint<S: ByteSink>(out: &mut S, mut value: u64) {
	while value >= 0x80 {
		out.push((value as u8) | 0x80);
		value >>= 7;
	}
	out.push(value as u8);
}

fn shared_len(left: &[u8], right: &[u8]) -> usize {
	left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

fn zigzag(value: u64) -> u64 {
	(value << 1) ^ (((value as i64) >> 63) as u64)
}

fn unzigzag(value: u64) -> u64 {
	(value >> 1) ^ (value & 1).wrapping_neg()
}

pub(crate) fn corrupt(cause: &str) -> ValueError {
	internal_error!("a stored row ttl block does not decode: {}", cause)
}
