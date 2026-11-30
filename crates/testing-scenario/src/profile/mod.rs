// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

pub const SCALES: [u64; 3] = [10_000, 100_000, 1_000_000];
pub const THREADS: [usize; 5] = [1, 2, 4, 8, 16];

pub struct Profile {
	pub name: String,
	pub threads: usize,
	pub stop: StopCondition,
	pub scale: Scale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopCondition {
	Iterations(u64),
	Duration(Duration),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scale {
	Rows(u64),
	Fixed,
}

impl Scale {
	pub fn rows(&self) -> u64 {
		match self {
			Scale::Rows(rows) => *rows,
			Scale::Fixed => 0,
		}
	}

	pub fn label(&self) -> String {
		match self {
			Scale::Fixed => "fixed".to_string(),
			Scale::Rows(rows) => scale_label(*rows),
		}
	}
}

pub fn scale_label(rows: u64) -> String {
	if rows >= 1_000_000 && rows.is_multiple_of(1_000_000) {
		format!("{}m", rows / 1_000_000)
	} else if rows >= 1_000 && rows.is_multiple_of(1_000) {
		format!("{}k", rows / 1_000)
	} else {
		rows.to_string()
	}
}

impl Profile {
	pub fn scaled(threads: usize, rows: u64, stop: StopCondition) -> Self {
		Self {
			name: format!("t{}_{}", threads, scale_label(rows)),
			threads,
			stop,
			scale: Scale::Rows(rows),
		}
	}

	pub fn fixed(threads: usize, stop: StopCondition) -> Self {
		Self {
			name: format!("t{}", threads),
			threads,
			stop,
			scale: Scale::Fixed,
		}
	}
}

pub fn scaled_matrix(threads: &[usize], scales: &[u64], stop: StopCondition) -> Vec<Profile> {
	let mut profiles = Vec::with_capacity(threads.len() * scales.len());
	for rows in scales {
		for count in threads {
			profiles.push(Profile::scaled(*count, *rows, stop));
		}
	}
	profiles
}

pub fn fixed_matrix(threads: &[usize], stop: StopCondition) -> Vec<Profile> {
	threads.iter().map(|count| Profile::fixed(*count, stop)).collect()
}

#[cfg(test)]
mod tests;
