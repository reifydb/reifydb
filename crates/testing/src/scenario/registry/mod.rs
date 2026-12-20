// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::scenario::{
	scenario::Scenario,
	scenarios::{join, key, ping, project, read, scan, write},
};

pub fn all() -> Vec<Scenario> {
	vec![
		ping::scenario(),
		read::scenario(),
		write::scenario(),
		scan::scenario(),
		join::scenario(),
		key::scenario(),
		project::scenario(),
	]
}

pub fn names() -> Vec<&'static str> {
	all().into_iter().map(|scenario| scenario.name).collect()
}

pub fn by_name(name: &str) -> Option<Scenario> {
	all().into_iter().find(|scenario| scenario.name == name)
}

#[cfg(test)]
mod tests;
