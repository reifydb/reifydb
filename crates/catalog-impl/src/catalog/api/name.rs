// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::name::{NameAllowed, NameCatalog, QualifiedName},
	error::kind::NameKind,
};
use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_transaction_api::{interceptor::target::HookTarget, transaction::Transaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::CatalogImpl;

impl NameCatalog for CatalogImpl {
	fn reject_name_taken(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
	) -> Result<(), ValueError> {
		CatalogImpl::reject_name_taken(self, txn, target, creating)
	}

	fn reject_name_taken_allowing(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
		allowed: NameAllowed,
	) -> Result<(), ValueError> {
		CatalogImpl::reject_name_taken_allowing(self, txn, target, creating, allowed)
	}

	fn reject_subscription_queue_namespace(
		&self,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		CatalogImpl::reject_subscription_queue_namespace(self, namespace, name)
	}

	fn reject_system_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		CatalogImpl::reject_system_namespace(self, txn, namespace, name)
	}

	fn find_namespace_leftover(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Option<(NameKind, String)>, ValueError> {
		CatalogImpl::find_namespace_leftover(self, txn, namespace)
	}

	fn check_hook_targets(&self, txn: &mut Transaction<'_>, targets: &[HookTarget]) -> Result<(), ValueError> {
		CatalogImpl::check_hook_targets(self, txn, targets)
	}
}
