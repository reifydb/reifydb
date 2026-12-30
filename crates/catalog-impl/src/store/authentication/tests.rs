// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::common::CommitVersion;
use reifydb_value::value::identity::IdentityId;

use super::*;

#[test]
fn test_convert_rejects_corrupt_properties_json() {
	let mut row = authentication::allocate();
	authentication::set_id(&mut row, 7);
	authentication::set_identity(&mut row, IdentityId::system());
	authentication::set_method(&mut row, "password");
	authentication::set_properties(&mut row, "not json");

	let multi = MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	};

	let err = convert_authentication(multi).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_127");
}
