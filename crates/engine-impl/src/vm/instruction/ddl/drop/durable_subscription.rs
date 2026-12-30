// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropDurableSubscriptionNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_durable_subscription(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropDurableSubscriptionNode,
) -> Result<Variable, ValueError> {
	let subscription = services.catalog.find_durable_subscription_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.id(),
		plan.subscription.text(),
	)?;

	let Some(subscription) = subscription else {
		if plan.if_exists {
			return result_rows(
				&["namespace", "subscription", "dropped"],
				vec![vec![
					Value::Utf8(plan.namespace.name().to_string()),
					Value::Utf8(plan.subscription.text().to_string()),
					Value::Bool(false),
				]],
			);
		}
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::DurableSubscription,
			namespace: plan.namespace.name().to_string(),
			name: plan.subscription.text().to_string(),
			fragment: plan.subscription.clone(),
		}
		.into());
	};

	let subscription_id = subscription.id;
	services.catalog.drop_durable_subscription(txn, subscription)?;

	result_rows(
		&["id", "namespace", "subscription", "dropped"],
		vec![vec![
			Value::Uint64(subscription_id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.subscription.text().to_string()),
			Value::Bool(true),
		]],
	)
}
