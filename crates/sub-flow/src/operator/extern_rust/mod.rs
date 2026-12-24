// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::interned::type_table_installed;

pub fn assert_type_table_installed() {
	assert!(
		type_table_installed(),
		"an extern-Rust operator library was entered before the host installed its type table through reifydb_install_type_table"
	);
}

#[cfg(test)]
mod tests;
