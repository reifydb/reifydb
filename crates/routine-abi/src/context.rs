// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::view::Row;
use reifydb_core::util::ioc::IocContainer;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{Value, identity::IdentityId, value_type::type_spec::TypeSpec},
};

use super::{Context, analyze::QueryAnalyzer, internal, output::ProcedureOutput, registry::Routines};

pub struct FunctionContext<'a> {
	pub fragment: Fragment,
	pub identity: IdentityId,
	pub runtime_context: &'a RuntimeContext,
	pub statement: &'a StatementContext,
	pub input_types: &'a [TypeSpec],
}

impl internal::Internal for FunctionContext<'_> {}
impl Context for FunctionContext<'_> {
	type Args = [Value];
	type Output = Value;
}

pub struct GeneratorContext<'a> {
	pub fragment: Fragment,
	pub identity: IdentityId,
	pub runtime_context: &'a RuntimeContext,
	pub statement: &'a StatementContext,
	pub input_types: &'a [TypeSpec],
}

impl internal::Internal for GeneratorContext<'_> {}
impl Context for GeneratorContext<'_> {
	type Args = [Value];
	type Output = Vec<Row>;
}

pub struct ProcedureContext<'a, 'tx> {
	pub fragment: Fragment,
	pub identity: IdentityId,
	pub row_count: usize,
	pub runtime_context: &'a RuntimeContext,
	pub tx: &'a mut Transaction<'tx>,
	pub params: &'a Params,
	pub catalog: &'a Catalog,
	pub routines: &'a Routines,
	pub ioc: &'a IocContainer,
	pub analyzer: &'a dyn QueryAnalyzer,
}

impl internal::Internal for ProcedureContext<'_, '_> {}
impl Context for ProcedureContext<'_, '_> {
	type Args = [Value];
	type Output = ProcedureOutput;
}
