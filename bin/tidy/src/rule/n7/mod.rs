// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name},
};

const UNITS: [&str; 21] = [
	"ms", "us", "ns", "sec", "secs", "msec", "usec", "nsec", "millis", "micros", "nanos", "mins", "hr", "hrs",
	"kb", "mb", "gb", "kib", "mib", "gib", "pct",
];

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| breaks(name)).map(|name| name.line).collect()
}

fn breaks(name: &Name) -> bool {
	if !matches!(name.kind, Kind::Function | Kind::Value) || name.words.len() == 1 {
		return false;
	}
	name.words.last().is_some_and(|unit| UNITS.contains(&unit.as_str()))
}

#[cfg(test)]
mod tests;
