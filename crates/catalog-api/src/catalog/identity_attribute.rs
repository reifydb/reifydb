// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::identity::{IdentityAttribute, IdentityAttributeId, IdentityAttributeValue};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

pub trait IdentityAttributeCatalog {
	fn find_identity_attribute_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<IdentityAttribute>, ValueError>;

	fn list_identity_attributes(&self, txn: &mut Transaction<'_>) -> Result<Vec<IdentityAttribute>, ValueError>;

	fn create_identity_attribute(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		value_type: ValueType,
	) -> Result<IdentityAttribute, ValueError>;

	fn drop_identity_attribute(
		&self,
		txn: &mut AdminTransaction,
		id: IdentityAttributeId,
	) -> Result<(), ValueError>;

	fn set_identity_attribute_value(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: &IdentityAttribute,
		value: Value,
	) -> Result<IdentityAttributeValue, ValueError>;

	fn remove_identity_attribute_value(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		attribute: IdentityAttributeId,
	) -> Result<(), ValueError>;

	fn find_identity_attribute_values_for_attribute(
		&self,
		txn: &mut Transaction<'_>,
		attribute: IdentityAttributeId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError>;

	fn find_identity_attribute_values(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<IdentityAttributeValue>, ValueError>;
}
