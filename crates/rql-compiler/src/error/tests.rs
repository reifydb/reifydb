// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_source_not_found_display() {
	let err = ObjectNotFoundError {
		namespace: "public".to_string(),
		name: "users".to_string(),
		fragment: Fragment::None,
	};
	assert_eq!(err.to_string(), "Table or view 'users' does not exist");

	let err = ObjectNotFoundError {
		namespace: "myshape".to_string(),
		name: "users".to_string(),
		fragment: Fragment::None,
	};
	assert_eq!(err.to_string(), "Table or view 'myshape::users' does not exist");
}
