// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::catalog::id::object::ViewId};

use super::*;
use crate::store::windowed_view_group::shape::serialize_members;

#[test]
fn test_convert_keeps_member_declaration_order() {
	let members: Vec<ViewId> =
		[9, 3, 15, 1, 12, 7, 2, 14, 5, 11, 4, 13, 6, 10, 8].into_iter().map(ViewId).collect();
	let mut row = windowed_view_group::allocate();
	windowed_view_group::set_id(&mut row, 7);
	windowed_view_group::set_namespace(&mut row, 1);
	windowed_view_group::set_name(&mut row, "wide_group");
	windowed_view_group::set_flow(&mut row, 3);
	windowed_view_group::set_members(&mut row, &serialize_members(&members));

	let multi = MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	};

	let group = convert_windowed_view_group(multi).unwrap();
	assert_eq!(group.id, WindowedViewGroupId(7));
	assert_eq!(group.flow, FlowId(3));
	assert_eq!(group.members, members);
}
