// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::JoinType,
	flow::operator::{LookupObject, OperatorDef},
	interface::catalog::id::object::TableId,
	operator_with::LookupWith,
};

use super::OPERATOR_TYPE_NAMES;

#[test]
fn the_lookup_discriminator_names_the_lookup_row() {
	let lookup = OperatorDef::Lookup {
		join_type: JoinType::Inner,
		right: LookupObject::Table(TableId::persistent(1)),
		left: vec![],
		alias: None,
		with: LookupWith::default(),
	};
	assert_eq!(OPERATOR_TYPE_NAMES[lookup.discriminator() as usize], "lookup");
	assert_eq!(OPERATOR_TYPE_NAMES.len(), lookup.discriminator() as usize + 1, "lookup is the last type");
}
