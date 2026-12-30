// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{
	buffer::QueueId,
	object::{NamespaceId, ViewId},
};
use reifydb_transaction_api::{interceptor::target::HookTarget, transaction::Transaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::error::kind::NameKind;

#[derive(Debug, Clone, Copy)]
pub struct QualifiedName<'a> {
	pub namespace: NamespaceId,
	pub name: &'a Fragment,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NameAllowed {
	pub queue: Option<QueueId>,
	pub view: Option<ViewId>,
	pub namespace: Option<NamespaceId>,
	pub subscription_queue_namespace: bool,
}

pub trait NameCatalog {
	fn reject_name_taken(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
	) -> Result<(), ValueError>;

	fn reject_name_taken_allowing(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
		allowed: NameAllowed,
	) -> Result<(), ValueError>;

	fn reject_subscription_queue_namespace(
		&self,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError>;

	fn reject_system_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError>;

	fn find_namespace_leftover(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Option<(NameKind, String)>, ValueError>;

	fn check_hook_targets(&self, txn: &mut Transaction<'_>, targets: &[HookTarget]) -> Result<(), ValueError>;
}
