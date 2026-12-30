// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::key::catalog::handler::TestKey;
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{cache::CatalogCache, store::test::test_from_row};

pub(crate) fn load_tests(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	for entry in rx.range(TestKey::full_scan(), RangeScope::All, 1024)? {
		let test = test_from_row(EncodedCatalogRow::view(&entry?.bytes));
		catalog.set_test(test.id, Some(test));
	}
	Ok(())
}
