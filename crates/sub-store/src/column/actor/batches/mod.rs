// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{system_columns::SystemColumn, value_type::ValueType};

pub fn system_column_schema(partitioned: bool) -> Vec<(String, ValueType)> {
	SystemColumn::ALL
		.into_iter()
		.filter(|sc| *sc != SystemColumn::Partitions || partitioned)
		.filter(|sc| *sc != SystemColumn::Sequence)
		.map(|sc| (sc.name().to_string(), sc.ty()))
		.collect()
}

#[cfg(test)]
mod tests;
