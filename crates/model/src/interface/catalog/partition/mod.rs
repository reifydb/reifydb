// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;
use serde::{Deserialize, Serialize};

use crate::{interface::catalog::column::Column, internal_error};

const COLUMN_SEPARATOR: char = ',';
const MODE_SEPARATOR: char = ':';

const VALUE_MODE_MARKER: &str = "value";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PartitionMode {
	Stored,
	Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PartitionColumn {
	pub name: String,
	pub mode: PartitionMode,
}

impl PartitionColumn {
	pub fn stored(name: impl Into<String>) -> Self {
		Self {
			name: name.into(),
			mode: PartitionMode::Stored,
		}
	}

	pub fn value(name: impl Into<String>) -> Self {
		Self {
			name: name.into(),
			mode: PartitionMode::Value,
		}
	}
}

pub fn encode_partition_by(partition_by: &[PartitionColumn]) -> String {
	partition_by
		.iter()
		.map(|column| match column.mode {
			PartitionMode::Stored => column.name.clone(),
			PartitionMode::Value => format!("{}{}{}", column.name, MODE_SEPARATOR, VALUE_MODE_MARKER),
		})
		.collect::<Vec<_>>()
		.join(&COLUMN_SEPARATOR.to_string())
}

pub fn declare_partition_by(partition_by: &[PartitionColumn], columns: &[Column]) -> String {
	partition_by
		.iter()
		.map(|declared| {
			let dictionary = columns.iter().any(|c| c.name == declared.name && c.dictionary_id.is_some());
			match (declared.mode, dictionary) {
				(PartitionMode::Value, _) => format!("dictionary::value({})", declared.name),
				(PartitionMode::Stored, true) => format!("dictionary::id({})", declared.name),
				(PartitionMode::Stored, false) => declared.name.clone(),
			}
		})
		.collect::<Vec<_>>()
		.join(", ")
}

pub fn decode_partition_by(stored: &str) -> Result<Vec<PartitionColumn>, ValueError> {
	if stored.is_empty() {
		return Ok(Vec::new());
	}
	stored.split(COLUMN_SEPARATOR)
		.map(|column| match column.split_once(MODE_SEPARATOR) {
			None => Ok(PartitionColumn::stored(column)),
			Some((name, VALUE_MODE_MARKER)) => Ok(PartitionColumn::value(name)),
			Some((name, mode)) => Err(internal_error!(
				"stored partition column {} carries the unknown mode {}",
				name,
				mode
			)),
		})
		.collect()
}

#[cfg(test)]
mod tests;
