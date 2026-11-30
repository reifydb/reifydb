// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use dashmap::DashMap;
use once_cell::sync::Lazy;

static CALLSITE_NAMES: Lazy<DashMap<u64, &'static str>> = Lazy::new(DashMap::new);

pub fn register(callsite_id: u64, name: &'static str) {
	CALLSITE_NAMES.entry(callsite_id).or_insert(name);
}

pub fn resolve(callsite_id: u64) -> Option<&'static str> {
	CALLSITE_NAMES.get(&callsite_id).map(|r| *r.value())
}

#[cfg(test)]
mod tests;
