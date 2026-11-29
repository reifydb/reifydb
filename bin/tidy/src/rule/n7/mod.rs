// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, name::Name, position::Line};

const UNITS: [&str; 21] = [
	"ms", "us", "ns", "sec", "secs", "msec", "usec", "nsec", "millis", "micros", "nanos", "mins", "hr", "hrs",
	"kb", "mb", "gb", "kib", "mib", "gib", "pct",
];

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::ends_in_unit)
}

impl Name {
	fn ends_in_unit(&self) -> bool {
		if self.is_single_word_or_type() {
			return false;
		}
		self.words.last().is_some_and(|unit| UNITS.contains(&unit.as_str()))
	}
}

#[cfg(test)]
mod tests;
