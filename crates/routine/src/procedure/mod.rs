// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod ephemeral_subscription;
pub mod identity;
pub mod testing;

pub mod clock;
pub mod graphql;
pub mod queue;
pub mod rql;
pub mod set;
pub mod storage;

use std::sync::Arc;

use reifydb_codec::row::view::Row;
use reifydb_routine_abi::{output::ProcedureOutput, registry::RoutinesConfigurator};
use reifydb_value::value::{Value, value_type::type_spec::TypeSpec};

pub fn in_process_procedures_default(builder: RoutinesConfigurator) -> RoutinesConfigurator {
	let builder = builder
		.register_builtin_procedure(Arc::new(set::config::SetConfigProcedure::new()))
		.register_builtin_procedure(Arc::new(storage::advance::StorageAdvanceProcedure::new()))
		.register_builtin_procedure(Arc::new(clock::set::ClockSetProcedure::new()))
		.register_builtin_procedure(Arc::new(clock::advance::ClockAdvanceProcedure::new()))
		.register_builtin_procedure(Arc::new(identity::inject::IdentityInject::new()))
		.register_builtin_procedure(Arc::new(identity::set_attribute::SetIdentityAttribute::new()))
		.register_builtin_procedure(Arc::new(identity::remove_attribute::RemoveIdentityAttribute::new()))
		.register_builtin_procedure(Arc::new(
			ephemeral_subscription::inspect::InspectEphemeralSubscription::new(),
		))
		.register_builtin_procedure(Arc::new(queue::claim::QueueClaim::new()))
		.register_builtin_procedure(Arc::new(queue::ack::QueueAck::new()))
		.register_builtin_procedure(Arc::new(queue::fail::QueueFail::new()))
		.register_builtin_procedure(Arc::new(queue::kill::QueueKill::new()))
		.register_builtin_procedure(Arc::new(queue::extend::QueueExtend::new()))
		.register_builtin_procedure(Arc::new(queue::replay::QueueReplay::new()))
		.register_builtin_procedure(Arc::new(rql::tokenize::RqlTokenize::new()))
		.register_builtin_procedure(Arc::new(rql::ast::RqlAst::new()))
		.register_builtin_procedure(Arc::new(rql::logical::RqlLogical::new()))
		.register_builtin_procedure(Arc::new(rql::explain::RqlExplain::new()))
		.register_builtin_procedure(Arc::new(rql::explain_analyze::RqlExplainAnalyze::new()))
		.register_builtin_procedure(Arc::new(graphql::explain::GraphqlExplain::new()))
		.register_builtin_procedure(Arc::new(graphql::explain_import::GraphqlExplainImport::new()))
		.register_builtin_procedure(Arc::new(graphql::import::GraphqlImport::new()));
	testing::register_testing_native_procedures(builder)
}

pub(crate) fn named_columns(columns: &[(&str, TypeSpec)]) -> Vec<(String, TypeSpec)> {
	columns.iter().map(|(name, type_spec)| (name.to_string(), type_spec.clone())).collect()
}

pub(crate) fn value_type_spec(value: &Value) -> TypeSpec {
	TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	}
}

pub(crate) fn overlay_row(values: impl IntoIterator<Item = Value>) -> Row {
	Row::new(Default::default(), values.into_iter().collect())
}

pub(crate) fn single_row_output<'a>(values: impl IntoIterator<Item = (&'a str, Value)>) -> ProcedureOutput {
	let (columns, values): (Vec<_>, Vec<_>) =
		values.into_iter().map(|(name, value)| ((name.to_string(), value_type_spec(&value)), value)).unzip();
	ProcedureOutput {
		columns,
		rows: vec![overlay_row(values)],
	}
}
