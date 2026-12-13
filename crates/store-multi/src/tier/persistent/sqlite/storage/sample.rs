// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	hash::{BuildHasherDefault, Hasher},
};

use reifydb_core::{error::diagnostic::internal::internal, interface::store::EntryKind};
use reifydb_value::{byte_size::ByteSize, count::Count, error, error::ValueError, util::hash::xxh3_64};
use rusqlite::{Connection, Transaction};

use crate::tier::persistent::{
	EstimatedTableSize,
	sqlite::entry::{current_table_name, current_table_name_to_entry},
};

const SAMPLE_KEYS: usize = 4096;

const PICK_SHIFT: u32 = 32;

const REMOVED: u64 = u64::MAX;

#[derive(Default)]
pub(super) struct KeyHasher(u64);

impl Hasher for KeyHasher {
	fn finish(&self) -> u64 {
		self.0
	}

	fn write(&mut self, _bytes: &[u8]) {
		unreachable!("only key hashes are hashed here")
	}

	fn write_u64(&mut self, hash: u64) {
		self.0 = hash;
	}
}

pub(super) type ByKeyHash<V> = HashMap<u64, V, BuildHasherDefault<KeyHasher>>;

#[derive(Default)]
struct SizeSample {
	level: u32,
	bytes: u64,
	sizes: ByKeyHash<u64>,
}

impl SizeSample {
	fn set(&mut self, hash: u64, size: u64) {
		self.bytes += size;
		if let Some(previous) = self.sizes.insert(hash, size) {
			self.bytes -= previous;
		}
	}

	fn remove(&mut self, hash: u64) {
		if let Some(previous) = self.sizes.remove(&hash) {
			self.bytes -= previous;
		}
	}

	fn raise(&mut self, level: u32) {
		if level == self.level {
			return;
		}
		self.level = level;
		self.sizes.retain(|hash, _| picked(*hash, level));
		self.bytes = self.sizes.values().sum();
	}

	fn level_after(&self, sizes: &ByKeyHash<Option<u64>>) -> u32 {
		let mut level = self.level;
		let mut kept = self.sizes.len();
		for (hash, size) in sizes {
			match (size.is_some(), self.sizes.contains_key(hash)) {
				(true, false) => kept += 1,
				(false, true) => kept -= 1,
				_ => {}
			}
		}
		while kept > SAMPLE_KEYS {
			level += 1;
			let untouched = self
				.sizes
				.keys()
				.filter(|hash| picked(**hash, level) && !sizes.contains_key(hash))
				.count();
			let written =
				sizes.iter().filter(|(hash, size)| size.is_some() && picked(**hash, level)).count();
			kept = untouched + written;
		}
		level
	}
}

pub(super) struct SampleChange {
	level: u32,
	sizes: ByKeyHash<Option<u64>>,
}

impl SampleChange {
	pub(super) fn pick(&self, key: &[u8]) -> Option<u64> {
		let hash = xxh3_64(key).0;
		picked(hash, self.level).then_some(hash)
	}

	pub(super) fn record(&mut self, hash: u64, size: Option<u64>) {
		self.sizes.insert(hash, size);
	}

	fn settle(&mut self, sample: Option<&SizeSample>) -> bool {
		let empty = SizeSample::default();
		let sample = sample.unwrap_or(&empty);
		self.sizes.retain(|hash, size| sample.sizes.get(hash).copied() != *size);
		self.level = sample.level_after(&self.sizes);
		self.sizes.retain(|hash, _| picked(*hash, self.level));
		!self.sizes.is_empty() || self.level != sample.level
	}

	fn apply(self, sample: &mut SizeSample) {
		sample.raise(self.level);
		for (hash, size) in self.sizes {
			match size {
				Some(size) => sample.set(hash, size),
				None => sample.remove(hash),
			}
		}
	}
}

#[derive(Default)]
pub(super) struct SizeSamples {
	tables: HashMap<EntryKind, SizeSample>,
	listed: usize,
}

impl SizeSamples {
	pub(super) fn load(conn: &Connection) -> Self {
		let mut samples = Self::default();
		let saved: i64 = conn
			.query_row(
				"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'multi_size_sample'",
				[],
				|row| row.get(0),
			)
			.expect("size sample table probe failed");
		if saved == 0 {
			return samples;
		}
		let mut stmt = conn
			.prepare(r#"SELECT changes FROM "multi_size_sample" ORDER BY id"#)
			.expect("size sample read could not be prepared");
		let lists = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0)).expect("size sample read failed");
		for list in lists {
			let mut list = ListReader(&list.expect("size sample list could not be read"));
			while let Some((table, change)) = list.next_change() {
				samples.listed += change.sizes.len();
				change.apply(samples.tables.entry(table).or_default());
			}
		}
		samples
	}

	pub(super) fn estimated_sizes(&self) -> Vec<EstimatedTableSize> {
		self.tables
			.iter()
			.map(|(table, sample)| EstimatedTableSize {
				table: *table,
				rows: Count::new((sample.sizes.len() as u64) << sample.level),
				bytes: ByteSize::from_bytes(sample.bytes << sample.level),
			})
			.collect()
	}

	pub(super) fn change_of(&self, table: EntryKind) -> SampleChange {
		SampleChange {
			level: self.tables.get(&table).map_or(0, |sample| sample.level),
			sizes: ByKeyHash::default(),
		}
	}

	pub(super) fn save(
		&self,
		tx: &Transaction<'_>,
		changes: &mut HashMap<EntryKind, SampleChange>,
	) -> Result<usize, ValueError> {
		let mut list = Vec::new();
		let mut changed = 0;
		for (table, change) in changes.iter_mut() {
			if !change.settle(self.tables.get(table)) {
				continue;
			}
			changed += change.sizes.len();
			let sizes = change.sizes.iter().map(|(hash, size)| (*hash, size.unwrap_or(REMOVED)));
			push_change(&mut list, *table, change.level, sizes);
		}
		if list.is_empty() {
			return Ok(self.listed);
		}
		tx.execute_batch(
			r#"CREATE TABLE IF NOT EXISTS "multi_size_sample" (id INTEGER PRIMARY KEY, changes BLOB NOT NULL)"#,
		)
		.map_err(|e| error!(internal(format!("Failed to ensure multi_size_sample: {}", e))))?;

		let kept: usize = self.tables.values().map(|sample| sample.sizes.len()).sum();
		let listed = if self.listed + changed > kept.max(SAMPLE_KEYS) * 2 {
			self.merge(tx)?;
			kept
		} else {
			self.listed
		};
		insert_list(tx, &list)?;
		Ok(listed + changed)
	}

	fn merge(&self, tx: &Transaction<'_>) -> Result<(), ValueError> {
		tx.execute(r#"DELETE FROM "multi_size_sample""#, [])
			.map_err(|e| error!(internal(format!("Failed to clear the size sample lists: {}", e))))?;
		for (table, sample) in &self.tables {
			let mut list = Vec::new();
			push_change(
				&mut list,
				*table,
				sample.level,
				sample.sizes.iter().map(|(hash, size)| (*hash, *size)),
			);
			insert_list(tx, &list)?;
		}
		Ok(())
	}

	pub(super) fn apply(&mut self, changes: HashMap<EntryKind, SampleChange>, listed: usize) {
		for (table, change) in changes {
			change.apply(self.tables.entry(table).or_default());
		}
		self.listed = listed;
	}
}

fn picked(hash: u64, level: u32) -> bool {
	(hash >> PICK_SHIFT) & ((1u64 << level) - 1) == 0
}

fn insert_list(tx: &Transaction<'_>, list: &[u8]) -> Result<(), ValueError> {
	tx.prepare_cached(r#"INSERT INTO "multi_size_sample" (changes) VALUES (?1)"#)
		.map_err(|e| error!(internal(format!("Failed to prepare size sample list: {}", e))))?
		.execute([list])
		.map_err(|e| error!(internal(format!("Failed to write size sample list: {}", e))))?;
	Ok(())
}

fn push_change(list: &mut Vec<u8>, table: EntryKind, level: u32, sizes: impl ExactSizeIterator<Item = (u64, u64)>) {
	let name = current_table_name(table);
	list.extend_from_slice(&(name.len() as u32).to_le_bytes());
	list.extend_from_slice(name.as_bytes());
	list.extend_from_slice(&level.to_le_bytes());
	list.extend_from_slice(&(sizes.len() as u32).to_le_bytes());
	for (hash, size) in sizes {
		list.extend_from_slice(&hash.to_le_bytes());
		list.extend_from_slice(&size.to_le_bytes());
	}
}

struct ListReader<'a>(&'a [u8]);

impl ListReader<'_> {
	fn next_change(&mut self) -> Option<(EntryKind, SampleChange)> {
		if self.0.is_empty() {
			return None;
		}
		let length = self.read_u32() as usize;
		let name = str::from_utf8(self.read(length)).expect("a size sample list names its tables in utf-8");
		let table = current_table_name_to_entry(name).expect("a size sample list only names current tables");
		let level = self.read_u32();
		let count = self.read_u32();
		let sizes = (0..count)
			.map(|_| {
				let hash = self.read_u64();
				let size = self.read_u64();
				(hash, (size != REMOVED).then_some(size))
			})
			.collect();
		Some((
			table,
			SampleChange {
				level,
				sizes,
			},
		))
	}

	fn read(&mut self, length: usize) -> &[u8] {
		let (head, rest) = self.0.split_at(length);
		self.0 = rest;
		head
	}

	fn read_u32(&mut self) -> u32 {
		u32::from_le_bytes(self.read(4).try_into().expect("four bytes were read"))
	}

	fn read_u64(&mut self) -> u64 {
		u64::from_le_bytes(self.read(8).try_into().expect("eight bytes were read"))
	}
}
