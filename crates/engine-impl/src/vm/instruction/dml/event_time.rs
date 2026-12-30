// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine_api::error::EngineError;
use reifydb_model::{common::TimeSource, interface::catalog::namespace::Namespace, internal_error};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::query::QueryPlan;
use reifydb_value::error::ValueError;

pub(crate) fn reject_event_time_assignment(
	kind: &'static str,
	namespace: &Namespace,
	name: &str,
	time: &TimeSource,
	input: &QueryPlan,
) -> Result<(), ValueError> {
	let Some(column) = time.ts() else {
		return Ok(());
	};
	let QueryPlan::Patch(patch) = input else {
		return Err(internal_error!("update of {} {} has no patch at the top of its input", kind, name));
	};
	for assignment in &patch.assignments {
		let Expression::Alias(alias) = assignment else {
			continue;
		};
		if alias.alias.name() == column {
			return Err(EngineError::EventTimeImmutable {
				kind,
				object: format!("{}::{}", namespace.name(), name),
				column: column.to_string(),
				fragment: alias.alias.0.clone(),
			}
			.into());
		}
	}
	Ok(())
}
