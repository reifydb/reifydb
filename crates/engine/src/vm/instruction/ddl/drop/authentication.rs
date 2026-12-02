// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::security::DropAuthenticationNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_authentication(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropAuthenticationNode,
) -> Result<RecordBatch, ValueError> {
	let user_name = plan.user.text();
	let method = plan.method.text();

	let user = if plan.if_exists {
		match services.catalog.find_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)? {
			Some(u) => u,
			None => {
				return single_row([
					("user", Value::Utf8(user_name.to_string())),
					("method", Value::Utf8(method.to_string())),
					("dropped", Value::Boolean(false)),
				]);
			}
		}
	} else {
		services.catalog.get_identity_by_name(&mut Transaction::Admin(&mut *txn), user_name)?
	};

	services.catalog.drop_authentication(txn, user.id, method)?;

	single_row([
		("user", Value::Utf8(user_name.to_string())),
		("method", Value::Utf8(method.to_string())),
		("dropped", Value::Boolean(true)),
	])
}
