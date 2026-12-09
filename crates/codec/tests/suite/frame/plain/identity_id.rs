// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	container::uuid_array::identityid_array, identity::IdentityId, uuid::Uuid7, value_type::ValueType,
};

use crate::frame::common::{ColumnData, data};

fn make(v: Vec<IdentityId>) -> ColumnData {
	data(ValueType::IdentityId, identityid_array(v))
}

crate::plain_tests! {
	typical: vec![
		IdentityId::new(Uuid7(uuid::Uuid::nil())),
		IdentityId::new(Uuid7(uuid::Uuid::max())),
	],
	boundary: vec![
		IdentityId::new(Uuid7(uuid::Uuid::nil())),
		IdentityId::new(Uuid7(uuid::Uuid::max())),
	],
	single: IdentityId::new(Uuid7(uuid::Uuid::nil())),
}
