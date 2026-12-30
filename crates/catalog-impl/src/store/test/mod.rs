// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use shape::test;

pub mod create;
pub mod drop;
pub mod list;
pub(crate) mod shape;

pub(crate) fn test_from_row(bytes: &EncodedCatalogRow) -> Test {
	Test {
		id: TestId(test::get_id(bytes)),
		namespace: NamespaceId(test::get_namespace(bytes)),
		name: test::get_name(bytes).to_string(),
		cases: test::try_get_cases(bytes).map(str::to_string),
		body: test::get_body(bytes).to_string(),
	}
}
