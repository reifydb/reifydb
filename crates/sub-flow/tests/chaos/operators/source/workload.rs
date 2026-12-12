// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! A corpus of dictionary-encoded rows.
//!
//! Driven encoded rather than plain because a source operator over plain columns is the identity
//! function, and a sweep against it would restate the workload. The interned column is the only part
//! of a source's contract that can be wrong.

use std::{collections::BTreeMap, sync::Arc};

use rand::{RngExt, rngs::StdRng};
use reifydb_codec::row::{shape::RowFamily, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::dictionary::Dictionary,
		change::{Change, Diff},
	},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_testing_chaos::operator::workload::{Lanes, Workload};
use reifydb_transaction::dictionary::DictionaryAllocatorRegistry;
use reifydb_value::value::{
	Value, datetime::DateTime, dictionary::DictionaryEntryId, row_number::RowNumber, system_columns::SystemColumn,
	value_type::interned::TypeRef,
};

pub const SYMBOL_COLUMN: &str = "sym";

pub const VALUE_COLUMN: &str = "v";

const BASE_MS: u64 = 1_000_000;

/// The pool the corpus interns from. Small on purpose: repeats are what make a decode serve the same
/// id twice, which is where an aliasing cache would show up.
pub const SYMBOLS: [&str; 4] = ["sol", "eth", "btc", "usdc"];

#[derive(Clone, Debug)]
pub struct SourceRow {
	pub number: RowNumber,
	pub symbol: &'static str,
	pub value: i64,
}

impl SourceRow {
	fn at(&self) -> DateTime {
		DateTime::from_epoch_millis(
			i64::try_from(BASE_MS + self.number.0).expect("row stamp fits in i64 millis"),
		)
		.expect("a row stamp is representable")
	}
}

/// Interns on demand and remembers what it handed out, so the oracle can state the decoded value
/// without asking the operator's own decode path.
pub struct SourceWorkload {
	pub dictionary: Dictionary,
	pub registry: DictionaryAllocatorRegistry,
	pub interned: Arc<Mutex<BTreeMap<&'static str, DictionaryEntryId>>>,
	pub family: RowFamily,
}

impl SourceWorkload {
	pub fn entry_id(&self, symbol: &'static str) -> DictionaryEntryId {
		let mut held = self.interned.lock();
		*held.entry(symbol).or_insert_with(|| {
			self.registry
				.intern_batch(&self.dictionary, &[Value::Utf8(symbol.to_string())])
				.expect("interning a symbol succeeds")
				.remove(0)
				.id
		})
	}

	fn columns(&self, rows: &[SourceRow]) -> Vec<Row> {
		rows.iter()
			.map(|row| {
				let at = Value::DateTime(row.at());
				let mut values = vec![
					self.entry_id(row.symbol).to_value(TypeRef::UTF8),
					Value::Int64(row.value),
					Value::Uint64(row.number.0),
				];
				for column in SystemColumn::ALL {
					match column {
						SystemColumn::RowNumbers | SystemColumn::Partitions => {}
						SystemColumn::CommitVersion => values.push(Value::Uint64(0)),
						SystemColumn::CreatedAt
						| SystemColumn::UpdatedAt
						| SystemColumn::Time
							if self.family.system_columns().contains(&column) =>
						{
							values.push(at.clone())
						}
						SystemColumn::Sequence
							if self.family.system_columns().contains(&column) =>
						{
							values.push(Value::Uint64(row.number.0))
						}
						_ => {}
					}
				}
				Row::new(Default::default(), values.into())
			})
			.collect()
	}

	fn change(&self, diff: Diff) -> Change {
		Change::from_flow(
			crate::operators::source::SOURCE,
			ChangeVersion::from(CommitVersion(1)),
			vec![diff],
			DateTime::default(),
		)
	}
}

impl Workload for SourceWorkload {
	type Row = SourceRow;

	fn sample(&self, rng: &mut StdRng, number: RowNumber) -> SourceRow {
		SourceRow {
			number,
			symbol: SYMBOLS[rng.random_range(0..SYMBOLS.len())],
			value: rng.random_range(1..=100i64),
		}
	}

	fn revalue(&self, rng: &mut StdRng, row: &SourceRow) -> SourceRow {
		// The symbol moves too, so the two halves of an update carry different ids.
		SourceRow {
			symbol: SYMBOLS[rng.random_range(0..SYMBOLS.len())],
			value: rng.random_range(1..=100i64),
			..row.clone()
		}
	}

	fn lanes(&self, row: &SourceRow) -> Lanes {
		Lanes {
			number: row.number.0,
			group: SYMBOLS.iter().position(|s| *s == row.symbol).expect("a drawn symbol is in the pool")
				as u64,
			coord: BASE_MS + row.number.0,
			value: row.value as u64,
		}
	}

	fn insert(&self, rows: &[SourceRow]) -> Change {
		self.change(Diff::insert(self.columns(rows)))
	}

	fn remove(&self, row: &SourceRow) -> Change {
		self.change(Diff::remove(self.columns(std::slice::from_ref(row))))
	}

	fn update(&self, pre: &SourceRow, post: &SourceRow) -> Change {
		self.change(Diff::update(
			self.columns(std::slice::from_ref(pre)),
			self.columns(std::slice::from_ref(post)),
		))
	}

	fn projection(&self) -> &[usize] {
		&[0, 1]
	}
}
