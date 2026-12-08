// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::drop::DropSeriesNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_series(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropSeriesNode,
) -> Result<Variable, ValueError> {
	let Some(series_id) = plan.series_id else {
		return result_rows(
			&["namespace", "series", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.series_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_series(&mut Transaction::Admin(txn), series_id)?;

	services.catalog.drop_series(txn, def)?;

	result_rows(
		&["namespace", "series", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.series_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
