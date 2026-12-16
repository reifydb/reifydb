// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	sync::Arc,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		layout::RowLayout,
		pod::EncodedPodRow,
		shape::RowShape,
		table::{EncodedTableRow, EncodedTableRowBuilder},
		view::Row,
	},
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, table_not_found},
		engine,
		index::primary_key_violation,
		query::column_not_found,
	},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			id::index::IndexId,
			key::PrimaryKey,
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			table::Table,
		},
		resolved::{ResolvedNamespace, object::ResolvedObject, table::ResolvedTable},
	},
	key::{any::TaggedKey, catalog::index::IndexEntryKey},
	partition::PartitionError,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{nodes::mutate::UpdateTableNode, query::QueryPlan};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber},
};

use super::{
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions, sumtype_variant_tags,
	},
	context::{TableTarget, WriteExecCtx},
	event_time::reject_event_time_assignment,
	input::{DmlInput, RowAddress, unknown_column},
	primary_key::{self, PrimaryKeyEncoder},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images, table_images},
};
use crate::{
	error::EngineError,
	partition::row_key_from_partition,
	policy::PolicyEvaluator,
	transaction::operation::table::{TableOperations, load_stored_shape},
	vm::{
		instruction::{
			dml::{coerce::InputFragments, time::RowTime},
			result::result_rows,
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

pub(crate) fn update_table(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateTableNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_update_table(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct TableUpdateWrite {
	target: ResolvedTable,
	namespace: Namespace,
	table: Table,
	shape: RowShape,
	context: QueryContext,
	fragments: InputFragments,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_update_table(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateTableNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, TableUpdateWrite), ValueError> {
	let UpdateTableNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, table) = resolve_update_table_target(services, txn, &target)?;
	reject_event_time_assignment("table", &namespace, &table.name, &table.time, &input)?;
	let shape = services.catalog.get_or_create_table_shape(txn, &table)?;
	let target_data = TableTarget {
		namespace: &namespace,
		table: &table,
		fragment: target.identifier(),
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_update_table_query_context(services, &target_data, &params, symbols, caller, statement);

	let fragments = InputFragments::of(&input);
	let input_node = compile_update_table_input(*input, txn, &context)?;
	let input = DmlInput::new(input_node, context.clone());
	let write = TableUpdateWrite {
		target,
		namespace,
		table,
		shape,
		context,
		fragments,
		returning,
		caller,
	};
	Ok((input, write))
}

impl TableUpdateWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = TableTarget {
			namespace: &self.namespace,
			table: &self.table,
			fragment: self.target.identifier(),
		};
		let exec = WriteExecCtx {
			services,
			symbols,
		};
		let has_returning = self.returning.is_some();
		let (updated_count, returned_rows, pre_rows) = run_table_update(
			&exec,
			txn,
			layout,
			rows,
			&self.fragments,
			&target_data,
			&self.shape,
			&self.context,
			has_returning,
		)?;

		let Some(returning_exprs) = &self.returning else {
			return update_table_result(&target_data, updated_count);
		};
		let posts = same_shape_images(&self.shape, returned_rows);
		let pres = table_images(&services.catalog, txn, &self.table, &self.shape, pre_rows)?;
		let pre = PreImage::Stored(pres);
		let images = image_rows(&services.catalog, txn, &self.shape, &self.table.columns, posts, pre)?;
		let transaction_context = txn.context();
		let statement = transaction_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &statement)
	}
}

#[inline]
fn resolve_update_table_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedTable,
) -> Result<(Namespace, Table), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let Some(table) = services.catalog.find_table_by_name(txn, namespace.id(), target.name())? else {
		let fragment = target.identifier().clone();
		return_error!(table_not_found(fragment.clone(), namespace_name, target.name(),));
	};
	Ok((namespace, table))
}

#[inline]
fn build_update_table_query_context(
	services: &Arc<Services>,
	target: &TableTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> QueryContext {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let table_ident = Fragment::internal(target.table.name.clone());
	let resolved_table = ResolvedTable::new(table_ident, resolved_namespace, target.table.clone());
	QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Table(resolved_table)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	}
}

#[inline]
fn compile_update_table_input(
	input: QueryPlan,
	transaction: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input, transaction, Arc::new(context.clone()))
}

type ReturnedRows = Vec<(RowNumber, EncodedBytes)>;

#[allow(clippy::too_many_arguments)]
fn run_table_update(
	exec: &WriteExecCtx<'_>,
	txn: &mut Transaction<'_>,
	layout: &RowLayout,
	input: &[Row],
	fragments: &InputFragments,
	target: &TableTarget<'_>,
	shape: &RowShape,
	context: &QueryContext,
	has_returning: bool,
) -> Result<(u64, ReturnedRows, ReturnedRows), ValueError> {
	if input.is_empty() {
		return Ok((0, Vec::new(), Vec::new()));
	}
	let evaluator = PolicyEvaluator::new(exec.services, exec.symbols);
	let compiled = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&target.table.name,
		DataOp::Update,
		PolicyTargetType::Table,
	)?;
	if let Some(compiled) = &compiled {
		let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
		for row in input {
			policies.enforce(row)?;
		}
	}
	if let Some(unknown) = unknown_column(layout, |name| target.table.columns.iter().any(|c| c.name == name)) {
		return_error!(column_not_found(fragments.column(unknown)));
	}
	let address = RowAddress::of(layout);
	if !address.has_row_number() {
		return_error!(engine::missing_row_number_column());
	}
	let partitioned = !target.table.partition_by.is_empty();
	if partitioned && !address.has_partition() {
		return Err(EngineError::MissingPartitionAddress {
			object: ObjectId::Table(target.table.id),
			operation: "UPDATE",
		}
		.into());
	}

	let mut row_numbers: Vec<RowNumber> = Vec::with_capacity(input.len());
	let mut sidecar_partitions: Vec<Option<Partition>> = Vec::with_capacity(input.len());
	for row in input {
		row_numbers.push(address.row_number(row)?);
		sidecar_partitions.push(address.partition(row)?);
	}
	let row_keys: Vec<TaggedKey> = row_numbers
		.iter()
		.zip(&sidecar_partitions)
		.map(|(&row_number, partition)| row_key_from_partition(target.table.id, partition.clone(), row_number))
		.collect();
	let old_rows: Vec<EncodedBytes> =
		txn.get(&row_keys)?.into_iter().map(|row| row.expect("bytes must exist for update").bytes).collect();
	if let Some(compiled) = compiled.as_ref().filter(|compiled| compiled.reads_row()) {
		let olds = table_images(
			&exec.services.catalog,
			txn,
			target.table,
			shape,
			row_numbers.iter().copied().zip(old_rows.iter().cloned()),
		)?;
		let images =
			image_rows(&exec.services.catalog, txn, shape, &target.table.columns, olds, PreImage::Omitted)?;
		let policies = evaluator.bind_rows(compiled, &images.layout, txn.identity(), true);
		for row in &images.rows {
			policies.enforce(row)?;
		}
	}

	let variant_tags = sumtype_variant_tags(&exec.services.catalog, txn, &target.table.columns)?;
	let pipeline = ColumnPipeline {
		columns: &target.table.columns,
		sequences: None,
		series_key: None,
		fragments,
		context,
		variant_tags: &variant_tags,
	};
	let slots = input_slots(layout, &target.table.columns);
	let mut cast = CastRows::default();
	for row in input {
		pipeline.cast_row(row, &slots, &mut cast)?;
	}
	intern_dictionary_columns(&exec.services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;
	let now = exec.services.runtime_context.clock.now();
	let times = RowTime::new(&target.table.name, &target.table.time, shape);
	let new_partitions = row_partitions(
		&exec.services.catalog,
		txn,
		&target.table.columns,
		&target.table.partition_by,
		cast.rows(),
	)?
	.rows;

	let pk_def = primary_key::get_primary_key(&exec.services.catalog, txn, target.table)?;
	let mut encoder: Option<PrimaryKeyEncoder> = None;
	let mut rotation = KeyRotation::default();
	let mut prepared_rows: Vec<EncodedTableRowBuilder> = Vec::with_capacity(cast.len());
	let mut partitions_out: Vec<Partition> = Vec::with_capacity(cast.len());
	let mut pre_by_row: HashMap<RowNumber, EncodedBytes> = HashMap::new();
	for (row_idx, &row_number) in row_numbers.iter().enumerate() {
		let mut row = shape.allocate_table();
		cast.write(shape, row_idx, &mut row);
		let partition = sidecar_partitions[row_idx].clone();

		if let Some(old) = &partition {
			if new_partitions[row_idx] != *old {
				return Err(PartitionError::ImmutablePartitionColumn {
					object: ObjectId::Table(target.table.id),
				}
				.into());
			}
		}

		let old_row = &old_rows[row_idx];
		if let Some(pk_def) = &pk_def {
			let encoder = match &mut encoder {
				Some(encoder) => encoder,
				None => encoder.insert(PrimaryKeyEncoder::new(pk_def, target.table)?),
			};
			let fingerprint = EncodedTableRow::view(old_row).fingerprint();
			let loaded;
			let pre_shape = if fingerprint == shape.fingerprint() {
				shape
			} else {
				loaded = load_stored_shape(&exec.services.catalog, txn, target.table, fingerprint)?;
				&loaded
			};
			rotation.rotate(txn, target, shape, pre_shape, pk_def, encoder, old_row, &row, row_number)?;
		}

		if has_returning {
			pre_by_row.insert(row_number, old_row.clone());
		}
		let old_row = EncodedTableRow::view(old_row);
		let old_created_at = old_row.created_at();
		let old_time = old_row.time();
		row.set_timestamps(old_created_at, now);
		if let Some(time) = times.updated(&row, old_time)? {
			row.set_time(time);
		}

		prepared_rows.push(row);
		if let Some(p) = partition {
			partitions_out.push(p);
		}
	}

	rotation.write(txn)?;
	let key_columns = encoder.as_ref().map(PrimaryKeyEncoder::key_columns).unwrap_or_default();
	let stored = txn.update_table(
		target.table,
		&row_numbers,
		&partitions_out,
		&mut prepared_rows,
		&key_columns,
		&old_rows,
		&exec.services.catalog,
	)?;
	let updated_count = stored.len() as u64;
	let mut returned_rows: ReturnedRows = Vec::new();
	let mut pre_rows: ReturnedRows = Vec::new();
	if has_returning {
		for (row_number, _) in &stored {
			let pre = pre_by_row
				.remove(row_number)
				.expect("every stored row must carry the pre image read before its write");
			pre_rows.push((*row_number, pre));
		}
		returned_rows = stored;
	}
	Ok((updated_count, returned_rows, pre_rows))
}

#[derive(Default)]
struct KeyRotation {
	removed: BTreeSet<EncodedKey>,
	added: BTreeSet<EncodedKey>,
	removes: Vec<(TaggedKey, Option<EncodedBytes>)>,
	sets: Vec<(TaggedKey, EncodedBytes)>,
}

impl KeyRotation {
	#[allow(clippy::too_many_arguments)]
	fn rotate(
		&mut self,
		txn: &mut Transaction<'_>,
		target: &TableTarget<'_>,
		shape: &RowShape,
		pre_shape: &RowShape,
		pk_def: &PrimaryKey,
		encoder: &PrimaryKeyEncoder,
		pre_row: &[u8],
		new_row: &[u8],
		row_number: RowNumber,
	) -> Result<(), ValueError> {
		let index = IndexId::primary(pk_def.id);
		let pre_key: TaggedKey =
			IndexEntryKey::new(target.table.id, index, encoder.encode(pre_shape, pre_row)).into();
		let post_key: TaggedKey =
			IndexEntryKey::new(target.table.id, index, encoder.encode(shape, new_row)).into();
		let pre_encoded = pre_key.encode();
		let post_encoded = post_key.encode();
		if pre_encoded != post_encoded {
			self.added.remove(&pre_encoded);
			self.removed.insert(pre_encoded);
			self.removes.push((pre_key, None));

			let taken = if self.added.contains(&post_encoded) {
				true
			} else if self.removed.contains(&post_encoded) {
				false
			} else {
				txn.contains(&[post_key.clone()])?[0]
			};
			if taken {
				let key_columns = pk_def.columns.iter().map(|c| c.name.clone()).collect();
				return_error!(primary_key_violation(
					target.fragment.clone(),
					target.table.name.clone(),
					key_columns
				));
			}
		}
		self.removed.remove(&post_encoded);
		self.added.insert(post_encoded);
		self.sets.push((post_key, EncodedPodRow::new(&u64::from(row_number).to_be_bytes()).into_bytes()));
		Ok(())
	}

	fn write(self, txn: &mut Transaction<'_>) -> Result<(), ValueError> {
		txn.remove(self.removes)?;
		txn.set(self.sets)
	}
}

#[inline]
fn update_table_result(target: &TableTarget<'_>, updated: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "table", "updated"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.table.name.clone()),
			Value::Uint64(updated),
		]],
	)
}
