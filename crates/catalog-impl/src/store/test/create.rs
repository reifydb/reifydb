// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, test::Test},
	key::{
		catalog::handler::TestKey,
		namespace::{NamespaceKey, NamespaceTestKey},
	},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{
		sequence::system::SystemSequence,
		test::shape::{test as test_shape, test_namespace},
	},
};

#[derive(Debug, Clone)]
pub struct TestToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub cases: Option<String>,
	pub body: String,
}

impl CatalogStore {
	pub(crate) fn create_test(txn: &mut AdminTransaction, to_create: TestToCreate) -> Result<Test, ValueError> {
		let namespace = to_create.namespace;
		let name = to_create.name.text();
		txn.mark_read(&NamespaceKey::new(namespace).into())?;
		txn.mark_range(NamespaceTestKey::full_scan(namespace))?;

		let id = SystemSequence::next_test_id(txn)?;

		let mut row = test_shape::allocate();
		test_shape::set_id(&mut row, u64::from(id));
		test_shape::set_namespace(&mut row, u64::from(namespace));
		test_shape::set_name(&mut row, name);
		match &to_create.cases {
			Some(cases) => test_shape::set_cases(&mut row, cases),
			None => test_shape::set_cases_none(&mut row),
		}
		test_shape::set_body(&mut row, &to_create.body);
		txn.set(vec![(TestKey::new(id).into(), row.freeze().into())])?;

		let mut ns_row = test_namespace::allocate();
		test_namespace::set_id(&mut ns_row, u64::from(id));
		test_namespace::set_name(&mut ns_row, name);
		txn.set(vec![(NamespaceTestKey::new(namespace, id).into(), ns_row.freeze().into())])?;

		Ok(Test {
			id,
			namespace,
			name: name.to_string(),
			cases: to_create.cases,
			body: to_create.body,
		})
	}
}
