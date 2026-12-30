// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{object::NamespaceId, routine::TestId},
	key::namespace::NamespaceTestKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::test::shape::test_namespace};

impl CatalogStore {
	pub(crate) fn list_test_ids_in_namespace(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<TestId>, ValueError> {
		let stream = rx.range(NamespaceTestKey::full_scan(namespace), RangeScope::All, 1024)?;
		stream.map(|entry| Ok(TestId(test_namespace::get_id(EncodedCatalogRow::view(&entry?.bytes))))).collect()
	}
}
