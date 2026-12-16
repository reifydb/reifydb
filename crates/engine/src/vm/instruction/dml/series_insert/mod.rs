// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod input;
pub(crate) mod keys;
pub(crate) mod metadata;
pub(crate) mod variant_tag;

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, view::Row};
use reifydb_core::{
	error::diagnostic::catalog::{namespace_not_found, series_not_found},
	expression::Expression,
	interface::{
		catalog::{namespace::Namespace, object::ObjectId, series::Series, sumtype::SumType},
		resolved::buffer::ResolvedSeries,
	},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{nodes::mutate::InsertSeriesNode, query::QueryPlan};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions, return_error,
	value::{identity::IdentityId, row_number::RowNumber, sumtype::SumTypeId},
};
use tracing::instrument;

use crate::{
	transaction::operation::series::{SeriesRows, write_series_rows},
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			columns::{ColumnPipeline, sumtype_variant_tags},
			context::SeriesTarget,
			input::DmlInput,
			returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
			series_insert::{
				input::SeriesInput, keys::build_insert_series_query_context,
				metadata::insert_series_result,
			},
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode},
		},
	},
};

#[instrument(name = "mutate::series::insert", level = "trace", skip_all)]
pub(crate) fn insert_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_insert_series(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct SeriesInsertWrite {
	namespace: Namespace,
	series: Series,
	context: Arc<QueryContext>,
	fragments: InputFragments,
	tag: Option<SumType>,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_insert_series(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertSeriesNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, SeriesInsertWrite), ValueError> {
	let InsertSeriesNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, series) = resolve_insert_series_target(services, txn, &target)?;
	let target_data = SeriesTarget {
		namespace: &namespace,
		series: &series,
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_insert_series_query_context(services, &target_data, &params, symbols, caller, statement);
	let fragments = InputFragments::of(&input);
	let input_node = compile_series_input(*input, txn, &context)?;
	let tag = read_tag_sumtype(services, txn, &series)?;
	let input = DmlInput::new(input_node, (*context).clone());
	let write = SeriesInsertWrite {
		namespace,
		series,
		context,
		fragments,
		tag,
		returning,
		caller,
	};
	Ok((input, write))
}

impl SeriesInsertWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let series = &self.series;
		let target_data = SeriesTarget {
			namespace: &self.namespace,
			series,
		};
		let shape = services.catalog.get_or_create_series_shape(txn, series)?;
		let variant_tags = sumtype_variant_tags(&services.catalog, txn, &series.columns)?;
		let pipeline = build_series_pipeline(series, &self.fragments, &self.context, &variant_tags);
		let object = ObjectId::series(series.id);
		let wants_diff = txn.wants_flow_diff(object);
		let insert = SeriesInput {
			services,
			symbols,
			target: &target_data,
			tag: &self.tag,
			shape: &shape,
			pipeline,
			layout,
			rows,
			wants_diff,
		};
		let cast = insert.cast_input(txn)?;
		let prepared = insert.prepare(txn, &cast)?;
		let series_rows = SeriesRows {
			keys: prepared.storage,
			partitions: &prepared.partitions,
			rows: prepared.builders,
		};
		let written = write_series_rows(txn, series, &shape, series_rows)?;
		insert.track_written(txn, &prepared.row_numbers, &written);
		let inserted_count = count_inserted(&written);
		let returned_rows = collect_returned_rows(&self.returning, &prepared.row_numbers, &written);
		insert.write_metadata(txn, prepared.metadata, prepared.inserted_keys)?;

		let namespace_name = self.namespace.name();
		let Some(returning_exprs) = &self.returning else {
			return insert_series_result(namespace_name, &series.name, inserted_count);
		};
		let posts = same_shape_images(&shape, returned_rows);
		let images = image_rows(&services.catalog, txn, &shape, &series.columns, posts, PreImage::Absent)?;
		let returning_context = txn.context();
		let returning_statement = returning_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &returning_statement)
	}
}

fn compile_series_input(
	input: QueryPlan,
	transaction: &mut Transaction<'_>,
	context: &Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input, transaction, context.clone())
}

fn read_tag_sumtype(
	services: &Services,
	transaction: &mut Transaction<'_>,
	series: &Series,
) -> Result<Option<SumType>, ValueError> {
	series.tag.map(|tag| services.catalog.get_sumtype(transaction, tag)).transpose()
}

fn build_series_pipeline<'a>(
	series: &'a Series,
	fragments: &'a InputFragments,
	context: &'a QueryContext,
	variant_tags: &'a HashMap<SumTypeId, Vec<u8>>,
) -> ColumnPipeline<'a> {
	ColumnPipeline {
		columns: &series.columns,
		sequences: None,
		series_key: Some(&series.key),
		fragments,
		context,
		variant_tags,
	}
}

fn count_inserted(written: &[EncodedBytes]) -> u64 {
	written.len() as u64
}

fn collect_returned_rows(
	returning: &Option<Vec<Expression>>,
	row_numbers: &[RowNumber],
	written: &[EncodedBytes],
) -> Vec<(RowNumber, EncodedBytes)> {
	let returned_rows: Vec<(RowNumber, EncodedBytes)> = match returning {
		Some(_) => row_numbers.iter().copied().zip(written.iter().cloned()).collect(),
		None => Vec::new(),
	};
	reifydb_assertions! {
		let inserted_count = written.len();
		let collected = returned_rows.len();
		assert!(
			returning.is_none() || collected == inserted_count,
			"each inserted series row must contribute exactly one RETURNING row; a mismatch means \
			 the RETURNING rows disagree with what was committed, \
			 silently corrupting the RETURNING result (inserted={inserted_count}, collected={collected})"
		);
	}
	returned_rows
}

#[inline]
fn resolve_insert_series_target(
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
