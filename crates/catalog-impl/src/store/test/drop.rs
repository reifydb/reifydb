// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::test::Test,
	key::{catalog::handler::TestKey, namespace::NamespaceTestKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_test(txn: &mut AdminTransaction, test: &Test) -> Result<(), ValueError> {
		txn.remove(vec![
			(NamespaceTestKey::new(test.namespace, test.id).into(), None),
			(TestKey::new(test.id).into(), None),
		])
	}
}
