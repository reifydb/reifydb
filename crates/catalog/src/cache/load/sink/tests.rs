// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

use super::*;

#[test]
fn test_convert_rejects_corrupt_config_json() {
	let mut row = sink::allocate();
	sink::set_id(&mut row, 7);
	sink::set_namespace(&mut row, 1);
	sink::set_name(&mut row, "broken");
	sink::set_connector(&mut row, "test");
	sink::set_config(&mut row, "not json");
	sink::set_source_namespace(&mut row, 1);
	sink::set_source_name(&mut row, "origin");

	let multi = MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	};

	let err = convert_sink(multi).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_129");
}
