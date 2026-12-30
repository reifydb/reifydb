// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{error::RoutineError, output::ProcedureOutput};

pub trait QueryAnalyzer: Send + Sync {
	fn analyze(&self, tx: &mut Transaction<'_>, rql: &str, params: Params)
	-> Result<ProcedureOutput, RoutineError>;
}

pub fn explain_analyze_columns() -> Vec<(String, TypeSpec)> {
	[
		("idx", TypeSpec::bare(ValueType::Int32)),
		("depth", TypeSpec::bare(ValueType::Int32)),
		("parent", TypeSpec::optional(ValueType::Int32)),
		("kind", TypeSpec::bare(ValueType::Utf8)),
		("detail", TypeSpec::bare(ValueType::Utf8)),
		("rows_out", TypeSpec::bare(ValueType::Uint64)),
		("calls", TypeSpec::bare(ValueType::Uint64)),
		("ranges", TypeSpec::bare(ValueType::Uint64)),
		("gets", TypeSpec::bare(ValueType::Uint64)),
		("time", TypeSpec::bare(ValueType::Duration)),
		("total_ranges", TypeSpec::bare(ValueType::Uint64)),
		("total_gets", TypeSpec::bare(ValueType::Uint64)),
		("total_time", TypeSpec::bare(ValueType::Duration)),
		("compile_ranges", TypeSpec::bare(ValueType::Uint64)),
		("compile_gets", TypeSpec::bare(ValueType::Uint64)),
		("partitions", TypeSpec::optional(ValueType::Uint64)),
		("spans", TypeSpec::optional(ValueType::Uint64)),
	]
	.into_iter()
	.map(|(name, type_spec)| (name.to_string(), type_spec))
	.collect()
}
