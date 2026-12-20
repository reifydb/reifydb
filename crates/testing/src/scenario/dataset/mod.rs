// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb_value::value::Value;

pub const INSERT_BATCH_DEFAULT: usize = 1000;

pub type RowGenerator = fn(index: u64, scale: u64) -> Vec<Value>;

pub enum Dataset {
	Manual(ManualDataset),
	Generated(GeneratedDataset),
}

pub struct ManualDataset {
	pub ddl: Vec<String>,
	pub rows: Vec<String>,
}

pub struct GeneratedDataset {
	pub ddl: Vec<String>,
	pub seeds: Vec<TableSeed>,
}

pub struct TableSeed {
	pub table: &'static str,
	pub columns: &'static [&'static str],
	pub count: RowCount,
	pub row: RowGenerator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCount {
	Scaled,
	ScaledTimes(u64),
	Fixed(u64),
}

impl RowCount {
	pub fn resolve(&self, scale: u64) -> u64 {
		match self {
			RowCount::Scaled => scale,
			RowCount::ScaledTimes(factor) => scale.saturating_mul(*factor),
			RowCount::Fixed(count) => *count,
		}
	}
}

impl TableSeed {
	pub fn row_count(&self, scale: u64) -> u64 {
		self.count.resolve(scale)
	}

	pub fn rows(&self, scale: u64) -> SeedRows {
		let generator = self.row;
		let indexes = 0..self.row_count(scale);
		SeedRows {
			generator,
			indexes,
			scale,
		}
	}
}

pub struct SeedRows {
	generator: RowGenerator,
	indexes: Range<u64>,
	scale: u64,
}

impl Iterator for SeedRows {
	type Item = Vec<Value>;

	fn next(&mut self) -> Option<Vec<Value>> {
		let index = self.indexes.next()?;
		Some((self.generator)(index, self.scale))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.indexes.size_hint()
	}
}

impl Dataset {
	pub fn manual(ddl: Vec<String>, rows: Vec<String>) -> Self {
		Dataset::Manual(ManualDataset {
			ddl,
			rows,
		})
	}

	pub fn generated(ddl: Vec<String>, seeds: Vec<TableSeed>) -> Self {
		Dataset::Generated(GeneratedDataset {
			ddl,
			seeds,
		})
	}

	pub fn is_manual(&self) -> bool {
		matches!(self, Dataset::Manual(_))
	}

	pub fn ddl(&self) -> &[String] {
		match self {
			Dataset::Manual(dataset) => &dataset.ddl,
			Dataset::Generated(dataset) => &dataset.ddl,
		}
	}

	pub fn row_count(&self, scale: u64) -> u64 {
		match self {
			Dataset::Manual(dataset) => dataset.rows.len() as u64,
			Dataset::Generated(dataset) => dataset.seeds.iter().map(|seed| seed.row_count(scale)).sum(),
		}
	}
}

#[cfg(test)]
mod tests;
