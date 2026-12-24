// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::assert_type_table_installed;

#[test]
#[should_panic(expected = "before the host installed its type table")]
fn a_library_entered_before_the_host_installs_its_type_table_panics() {
	// Without the check a library would intern into its own table and hand the host ids that name other types.
	assert_type_table_installed();
}
