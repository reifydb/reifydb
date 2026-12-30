// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::identity_attribute::IdentityAttributeCatalog;
use reifydb_model::interface::catalog::identity::{IdentityAttribute, IdentityAttributeId, IdentityAttributeValue};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

use crate::catalog::CatalogImpl;

impl IdentityAttributeCatalog for CatalogImpl {
	fn find_identity_attribute_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<IdentityAttribute>, ValueError> {
		CatalogImpl::find_identity_attribute_by_name(self, txn, name)
	}

	fn list_identity_attributes(&self, txn: &mut Transaction<'_>) -> Result<Vec<IdentityAttribute>, ValueError> {
		CatalogImpl::list_identity_attributes(self, txn)
	}

	fn create_identity_attribute(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		value_type: ValueType,
	) -> Result<IdentityAttribute, ValueError> {
		CatalogImpl::create_identity_attribute(self, txn, name, value_type)
	}

	fn drop_identity_attribute(
		&self,
		txn: &mut AdminTransaction,
		id: IdentityAttributeId,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_identity_attribute(self, txn, id)
	}

	fn set_identity_attribute_value(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: &IdentityAttribute,
		value: Value,
	) -> Result<IdentityAttributeValue, ValueError> {
		CatalogImpl::set_identity_attribute_value(self, txn, identity, attribute, value)
	}

	fn remove_identity_attribute_value(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: IdentityAttributeId,
	) -> Result<(), ValueError> {
		CatalogImpl::remove_identity_attribute_value(self, txn, identity, attribute)
	}

	fn find_identity_attribute_values_for_attribute(
		&self,
		txn: &mut Transaction<'_>,
		attribute: IdentityAttributeId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError> {
		CatalogImpl::find_identity_attribute_values_for_attribute(self, txn, attribute)
	}

	fn find_identity_attribute_values(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError> {
		CatalogImpl::find_identity_attribute_values(self, txn, identity)
	}
}
