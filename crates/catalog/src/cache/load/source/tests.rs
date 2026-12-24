// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

use super::*;

#[test]
fn test_convert_rejects_corrupt_config_json() {
	let mut row = source::allocate();
	source::set_id(&mut row, 7);
	source::set_namespace(&mut row, 1);
	source::set_name(&mut row, "broken");
	source::set_connector(&mut row, "test");
	source::set_config(&mut row, "not json");
	source::set_target_namespace(&mut row, 1);
	source::set_target_name(&mut row, "target");

	let multi = MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	};

	let err = convert_source(multi).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_128");
}
