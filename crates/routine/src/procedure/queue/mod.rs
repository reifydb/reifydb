// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod ack;
pub mod claim;
pub mod extend;
pub mod fail;
pub mod kill;
pub mod replay;
pub mod token;

use reifydb_catalog_api::{
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_model::interface::catalog::{id::buffer::QueueId, queue::Queue};
use reifydb_routine_abi::error::{ArgumentType, QueueError, RoutineError};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};

pub(crate) fn require_command_transaction(procedure: &'static str, txn: &Transaction<'_>) -> Result<(), RoutineError> {
	if matches!(txn, Transaction::Query(..)) {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(procedure),
			reason: "must run in a command transaction".to_string(),
		});
	}
	Ok(())
}

pub(crate) fn utf8_arg(procedure: &'static str, value: &Value, argument_index: usize) -> Result<String, RoutineError> {
	match value {
		Value::Utf8(s) => Ok(s.clone()),
		other => Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(procedure),
			argument_index,
			expected: vec![ValueType::Utf8],
			actual: ArgumentType::of(other),
		}),
	}
}

pub(crate) fn resolve_queue_by_name(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	qualified_name: &str,
	fragment: &Fragment,
) -> Result<Queue, RoutineError> {
	let Some((namespace_name, queue_name)) = Catalog::split_qualified_name(qualified_name) else {
		return Err(not_found("", qualified_name, fragment));
	};

	let Some(namespace) = catalog.find_namespace_by_name(txn, &namespace_name)? else {
		return Err(not_found(&namespace_name, queue_name, fragment));
	};

	catalog.find_queue_by_name(txn, namespace.id(), queue_name)?
		.ok_or_else(|| not_found(&namespace_name, queue_name, fragment))
}

pub(crate) fn resolve_queue_by_id(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	queue: QueueId,
	fragment: &Fragment,
) -> Result<Queue, RoutineError> {
	catalog.find_queue(txn, queue)?.ok_or_else(|| not_found("", &queue.0.to_string(), fragment))
}

pub(crate) fn refuse_durable_subscription_queue(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	queue: &Queue,
) -> Result<(), RoutineError> {
	let Some(view) = catalog.find_view_by_name(txn, queue.namespace, &queue.name)? else {
		return Ok(());
	};
	let Some(subscription) = catalog.find_durable_subscription_by_view(txn, view.id())? else {
		return Ok(());
	};

	let queue_namespace = catalog.get_namespace(txn, queue.namespace)?;
	let subscription_namespace = catalog.get_namespace(txn, subscription.namespace)?;

	Err(QueueError::AccessRefused {
		queue: format!("{}::{}", queue_namespace.name(), queue.name),
		subscription: format!("{}::{}", subscription_namespace.name(), subscription.name),
	}
	.into())
}

fn not_found(namespace: &str, name: &str, fragment: &Fragment) -> RoutineError {
	CatalogError::NotFound {
		kind: CatalogObjectKind::Queue,
		namespace: namespace.to_string(),
		name: name.to_string(),
		fragment: fragment.clone(),
	}
	.into()
}
