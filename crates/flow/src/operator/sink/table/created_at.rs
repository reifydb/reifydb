// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use crate::operator::sink::table::CREATED_AT_CACHE_CAPACITY;

pub(crate) fn cached_created_at(cache: &HashMap<RowNumber, DateTime>, row_number: RowNumber) -> Option<DateTime> {
	cache.get(&row_number).copied().filter(|c| !c.is_epoch())
}

pub(crate) fn remember_created_at(
	cache: &mut HashMap<RowNumber, DateTime>,
	row_number: RowNumber,
	created_at: DateTime,
) {
	if created_at.is_epoch() {
		return;
	}
	if cache.len() >= CREATED_AT_CACHE_CAPACITY {
		cache.clear();
	}
	cache.insert(row_number, created_at);
}
