// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, hash_map},
	hash::{BuildHasherDefault, Hash, Hasher},
};

use reifydb_model::error::diagnostic::internal::internal;
use reifydb_value::{byte_size::ByteSize, count::Count, error, error::ValueError, util::hash::xxh3_64};
use rusqlite::{Connection, Transaction};

const SAMPLE_KEYS: usize = 4096;

const PICK_SHIFT: u32 = 32;

pub trait SampleDomain {
	const TABLE: &'static str;

	type Key: Eq + Hash;

	type Entry: PartialEq;

	fn bytes(entry: &Self::Entry) -> u64;

	fn write_key(key: &Self::Key, list: &mut Vec<u8>);

	fn read_key(list: &mut ListReader<'_>) -> Self::Key;

	fn write_entry(entry: Option<&Self::Entry>, list: &mut Vec<u8>);

	fn read_entry(list: &mut ListReader<'_>) -> Option<Self::Entry>;
}

#[derive(Default)]
pub struct KeyHasher(u64);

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

pub type ByKeyHash<V> = HashMap<u64, V, BuildHasherDefault<KeyHasher>>;

struct Sample<D: SampleDomain> {
	level: u32,
	bytes: u64,
	entries: ByKeyHash<D::Entry>,
}

impl<D: SampleDomain> Default for Sample<D> {
	fn default() -> Self {
		Self {
			level: 0,
			bytes: 0,
			entries: ByKeyHash::default(),
		}
	}
}

impl<D: SampleDomain> Sample<D> {
	fn set(&mut self, hash: u64, entry: D::Entry) {
		self.bytes += D::bytes(&entry);
		if let Some(previous) = self.entries.insert(hash, entry) {
			self.bytes -= D::bytes(&previous);
		}
	}

	fn remove(&mut self, hash: u64) {
		if let Some(previous) = self.entries.remove(&hash) {
			self.bytes -= D::bytes(&previous);
		}
	}

	fn raise(&mut self, level: u32) {
		if level == self.level {
			return;
		}
		self.level = level;
		self.entries.retain(|hash, _| picked(*hash, level));
		self.bytes = self.entries.values().map(D::bytes).sum();
	}

	fn level_after(&self, changed: &ByKeyHash<Option<D::Entry>>) -> u32 {
		let mut level = self.level;
		let mut kept = self.entries.len();
		for (hash, entry) in changed {
			match (entry.is_some(), self.entries.contains_key(hash)) {
				(true, false) => kept += 1,
				(false, true) => kept -= 1,
				_ => {}
			}
		}
		while kept > SAMPLE_KEYS {
			level += 1;
			let untouched = self
				.entries
				.keys()
				.filter(|hash| picked(**hash, level) && !changed.contains_key(hash))
				.count();
			let written =
				changed.iter().filter(|(hash, entry)| entry.is_some() && picked(**hash, level)).count();
			kept = untouched + written;
		}
		level
	}
}

pub struct SampleChange<D: SampleDomain> {
	level: u32,
	entries: ByKeyHash<Option<D::Entry>>,
}

impl<D: SampleDomain> SampleChange<D> {
	pub fn pick(&self, key: &[u8]) -> Option<u64> {
		let hash = xxh3_64(key).0;
		picked(hash, self.level).then_some(hash)
	}

	pub fn record(&mut self, hash: u64, entry: Option<D::Entry>) {
		self.entries.insert(hash, entry);
	}

	fn settle(&mut self, sample: Option<&Sample<D>>) -> bool {
		let empty = Sample::default();
		let sample = sample.unwrap_or(&empty);
		self.entries.retain(|hash, entry| sample.entries.get(hash) != entry.as_ref());
		self.level = sample.level_after(&self.entries);
		self.entries.retain(|hash, _| picked(*hash, self.level));
		!self.entries.is_empty() || self.level != sample.level
	}

	fn apply(self, sample: &mut Sample<D>) {
		sample.raise(self.level);
		for (hash, entry) in self.entries {
			match entry {
				Some(entry) => sample.set(hash, entry),
				None => sample.remove(hash),
			}
		}
	}
}

pub struct Samples<D: SampleDomain> {
	samples: HashMap<D::Key, Sample<D>>,
	listed: usize,
}

pub struct SampleEstimates<'samples, D>
where
	D: SampleDomain,
{
	samples: hash_map::Iter<'samples, D::Key, Sample<D>>,
}

impl<'samples, D> Iterator for SampleEstimates<'samples, D>
where
	D: SampleDomain,
{
	type Item = (&'samples D::Key, Count, ByteSize);

	fn next(&mut self) -> Option<(&'samples D::Key, Count, ByteSize)> {
		self.samples.next().map(|(key, sample)| {
			(
				key,
				Count::new((sample.entries.len() as u64) << sample.level),
				ByteSize::from_bytes(sample.bytes << sample.level),
			)
		})
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.samples.size_hint()
	}
}

impl<D: SampleDomain> Samples<D> {
	pub fn create_table(conn: &Connection) -> Result<(), ValueError> {
		conn.execute_batch(&format!(
			r#"CREATE TABLE IF NOT EXISTS "{}" (id INTEGER PRIMARY KEY, changes BLOB NOT NULL)"#,
			D::TABLE
		))
		.map_err(|e| error!(internal(format!("Failed to ensure {}: {}", D::TABLE, e))))
	}

	pub fn load(conn: &Connection) -> Self {
		let mut samples = Self {
			samples: HashMap::new(),
			listed: 0,
		};
		let saved: i64 = conn
			.query_row(
				"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
				[D::TABLE],
				|row| row.get(0),
			)
			.expect("size sample table probe failed");
		if saved == 0 {
			return samples;
		}
		let mut stmt = conn
			.prepare(&format!(r#"SELECT changes FROM "{}" ORDER BY id"#, D::TABLE))
			.expect("size sample read could not be prepared");
		let lists = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0)).expect("size sample read failed");
		for list in lists {
			let list = list.expect("size sample list could not be read");
			let mut list = ListReader(&list);
			while let Some((key, change)) = list.next_change::<D>() {
				samples.listed += change.entries.len();
				change.apply(samples.samples.entry(key).or_default());
			}
		}
		samples
	}

	pub fn estimates(&self) -> SampleEstimates<'_, D> {
		SampleEstimates {
			samples: self.samples.iter(),
		}
	}

	pub fn change_of(&self, key: &D::Key) -> SampleChange<D> {
		SampleChange {
			level: self.samples.get(key).map_or(0, |sample| sample.level),
			entries: ByKeyHash::default(),
		}
	}

	pub fn forget(&mut self, key: &D::Key) {
		self.samples.remove(key);
	}

	pub fn remove_where(&self, key: &D::Key, change: &mut SampleChange<D>, matches: impl Fn(&D::Entry) -> bool) {
		for entry in change.entries.values_mut() {
			if entry.as_ref().is_some_and(&matches) {
				*entry = None;
			}
		}
		let Some(sample) = self.samples.get(key) else {
			return;
		};
		for (hash, entry) in &sample.entries {
			if matches(entry) {
				change.entries.entry(*hash).or_insert(None);
			}
		}
	}

	pub fn save(
		&self,
		tx: &Transaction<'_>,
		changes: &mut HashMap<D::Key, SampleChange<D>>,
	) -> Result<usize, ValueError> {
		let mut list = Vec::new();
		let mut changed = 0;
		for (key, change) in changes.iter_mut() {
			if !change.settle(self.samples.get(key)) {
				continue;
			}
			changed += change.entries.len();
			let entries = change.entries.iter().map(|(hash, entry)| (*hash, entry.as_ref()));
			push_change::<D>(&mut list, key, change.level, entries);
		}
		if list.is_empty() {
			return Ok(self.listed);
		}
		Self::create_table(tx)?;

		let kept: usize = self.samples.values().map(|sample| sample.entries.len()).sum();
		let listed = if self.listed + changed > kept.max(SAMPLE_KEYS) * 2 {
			self.merge(tx)?;
			kept
		} else {
			self.listed
		};
		insert_list::<D>(tx, &list)?;
		Ok(listed + changed)
	}

	fn merge(&self, tx: &Transaction<'_>) -> Result<(), ValueError> {
		tx.execute(&format!(r#"DELETE FROM "{}""#, D::TABLE), [])
			.map_err(|e| error!(internal(format!("Failed to clear the size sample lists: {}", e))))?;
		for (key, sample) in &self.samples {
			let mut list = Vec::new();
			let entries = sample.entries.iter().map(|(hash, entry)| (*hash, Some(entry)));
			push_change::<D>(&mut list, key, sample.level, entries);
			insert_list::<D>(tx, &list)?;
		}
		Ok(())
	}

	pub fn apply(&mut self, changes: HashMap<D::Key, SampleChange<D>>, listed: usize) {
		for (key, change) in changes {
			change.apply(self.samples.entry(key).or_default());
		}
		self.listed = listed;
	}
}

fn picked(hash: u64, level: u32) -> bool {
	(hash >> PICK_SHIFT) & ((1u64 << level) - 1) == 0
}

fn insert_list<D: SampleDomain>(tx: &Transaction<'_>, list: &[u8]) -> Result<(), ValueError> {
	tx.execute(&format!(r#"INSERT INTO "{}" (changes) VALUES (?1)"#, D::TABLE), [list])
		.map_err(|e| error!(internal(format!("Failed to write size sample list: {}", e))))?;
	Ok(())
}

fn push_change<'a, D: SampleDomain>(
	list: &mut Vec<u8>,
	key: &D::Key,
	level: u32,
	entries: impl ExactSizeIterator<Item = (u64, Option<&'a D::Entry>)>,
) where
	D::Entry: 'a,
{
	D::write_key(key, list);
	list.extend_from_slice(&level.to_le_bytes());
	list.extend_from_slice(&(entries.len() as u32).to_le_bytes());
	for (hash, entry) in entries {
		list.extend_from_slice(&hash.to_le_bytes());
		D::write_entry(entry, list);
	}
}

pub struct ListReader<'a>(&'a [u8]);

impl<'a> ListReader<'a> {
	fn next_change<D: SampleDomain>(&mut self) -> Option<(D::Key, SampleChange<D>)> {
		if self.0.is_empty() {
			return None;
		}
		let key = D::read_key(self);
		let level = self.read_u32();
		let count = self.read_u32();
		let entries = (0..count).map(|_| (self.read_u64(), D::read_entry(self))).collect();
		Some((
			key,
			SampleChange {
				level,
				entries,
			},
		))
	}

	pub fn read(&mut self, length: usize) -> &'a [u8] {
		let (head, rest) = self.0.split_at(length);
		self.0 = rest;
		head
	}

	pub fn read_u32(&mut self) -> u32 {
		u32::from_le_bytes(self.read(4).try_into().expect("four bytes were read"))
	}

	pub fn read_u64(&mut self) -> u64 {
		u64::from_le_bytes(self.read(8).try_into().expect("eight bytes were read"))
	}
}
