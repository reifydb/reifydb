// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, identity::IdentityId, uuid::Uuid7, value_type::ValueType};

use crate::result_set::common::{ColumnData, data};

fn make(v: Vec<IdentityId>) -> ColumnData {
	data(ValueType::IdentityId, v.into_iter().map(Value::IdentityId))
}

crate::nones_tests! {
	values: vec![
		IdentityId::new(Uuid7(uuid::Uuid::nil())),
		IdentityId::new(Uuid7(uuid::Uuid::max())),
		IdentityId::new(Uuid7(uuid::Uuid::from_u128(1))),
		IdentityId::new(Uuid7(uuid::Uuid::from_u128(42))),
		IdentityId::new(Uuid7(uuid::Uuid::from_u128(u128::MAX - 1))),
	],
	inner_type: ValueType::IdentityId,
}
