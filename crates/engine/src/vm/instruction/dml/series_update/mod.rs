// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod input;
pub(crate) mod keys;

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::catalog::{namespace_not_found, series_not_found},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			series::Series,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedSeries, object::ResolvedObject},
	},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{nodes::mutate::UpdateSeriesNode, query::QueryPlan};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId},
};
use tracing::instrument;

use crate::vm::{
	instruction::{
		dml::{
			coerce::InputFragments,
			context::SeriesTarget,
			event_time::reject_event_time_assignment,
			input::DmlInput,
			returning::{PreImage, evaluate_returning, image_rows},
			series_update::{input::UpdateInput, keys::reject_series_row_key_assignment},
		},
		result::result_rows,
	},
	services::Services,
	volcano::{
		compile::compile,
		query::{QueryContext, QueryNode, query_budget},
	},
};

#[instrument(name = "mutate::series::update", level = "trace", skip_all)]
pub(crate) fn update_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_update_series(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct SeriesUpdateWrite {
	namespace: Namespace,
	series: Series,
	context: QueryContext,
	fragments: InputFragments,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_update_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, SeriesUpdateWrite), ValueError> {
	let UpdateSeriesNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, series) = resolve_update_series_target(services, txn, &target)?;
	reject_series_row_key_assignment(&namespace, &series, &input)?;
	reject_event_time_assignment("series", &namespace, &series.name, &series.time, &input)?;
	let target_data = SeriesTarget {
		namespace: &namespace,
		series: &series,
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_update_series_query_context(services, &target_data, &params, symbols, caller, statement);
	let fragments = InputFragments::of(&input);
	let input_node = compile_update_series_input(*input, txn, &context)?;
	let input = DmlInput::new(input_node, context.clone());
	let write = SeriesUpdateWrite {
		namespace,
		series,
		context,
		fragments,
		returning,
		caller,
	};
	Ok((input, write))
}

impl SeriesUpdateWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = SeriesTarget {
			namespace: &self.namespace,
			series: &self.series,
		};
		let shape = services.catalog.get_or_create_series_shape(txn, &self.series)?;
		let update = UpdateInput {
			services,
			symbols,
			target: &target_data,
			shape: &shape,
			context: &self.context,
			fragments: &self.fragments,
			layout,
			rows,
		};
		let updated = update.run(txn)?;
		let updated_count = updated.count();

		let Some(returning_exprs) = &self.returning else {
			return update_series_result(&target_data, updated_count);
		};
		let (posts, pres) = updated.into_images(&shape);
		let pre = PreImage::Stored(pres);
		let images = image_rows(&services.catalog, txn, &shape, &self.series.columns, posts, pre)?;
		let returning_context = txn.context();
		let returning_statement = returning_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &returning_statement)
	}
}

fn compile_update_series_input(
	input: QueryPlan,
	transaction: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input, transaction, Arc::new(context.clone()))
}

#[inline]
fn resolve_update_series_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedSeries,
) -> Result<(Namespace, Series), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let series_name = target.name();
	let Some(series) = services.catalog.find_series_by_name(txn, namespace.id(), series_name)? else {
		let fragment = Fragment::internal(target.name());
		return_error!(series_not_found(fragment, namespace_name, series_name));
	};
	Ok((namespace, series))
}

#[inline]
fn build_update_series_query_context(
	services: &Arc<Services>,
	target: &SeriesTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> QueryContext {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let series_ident = Fragment::internal(target.series.name.clone());
	let resolved_series = ResolvedSeries::new(series_ident, resolved_namespace, target.series.clone());
	QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Series(resolved_series)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	}
}

#[inline]
fn update_series_result(target: &SeriesTarget<'_>, updated: usize) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "series", "updated"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.series.name.to_string()),
			Value::Uint64(updated as u64),
		]],
	)
}
