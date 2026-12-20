// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	layout::RowLayout,
	ringbuffer::EncodedRingBufferRow,
	shape::RowShape,
	view::Row,
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, ringbuffer_not_found},
		engine,
		query::column_not_found,
	},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			ringbuffer::RingBuffer,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedRingBuffer, object::ResolvedObject},
	},
	internal_err,
	key::any::TaggedKey,
	partition::PartitionError,
};
use reifydb_policy::enforce::CompiledWritePolicies;
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::{nodes::mutate::UpdateRingBufferNode, query::QueryPlan};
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
	coerce::InputFragments,
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, keep_stored_values, row_partitions,
		sumtype_variant_tags,
	},
	context::RingBufferTarget,
	event_time::reject_event_time_assignment,
	input::{DmlInput, RowAddress, unknown_column},
	returning::{Image, PreImage, image_rows, run_returning, same_shape_images},
};
use crate::{
	policy::PolicyEvaluator,
	transaction::operation::ringbuffer::{RingBufferOperations, ringbuffer_key},
	vm::{
		instruction::{dml::time::RowTime, result::result_rows},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, io::IoSlot, query_budget},
		},
	},
};

pub(crate) struct RingBufferUpdateWrite {
	namespace: Namespace,
	ringbuffer: RingBuffer,
	shape: RowShape,
	context: QueryContext,
	fragments: InputFragments,
	returning: Option<Box<QueryPlan>>,
	caller: IdentityId,
}

pub(crate) fn prepare_update_ringbuffer(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateRingBufferNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
	io: Option<IoSlot>,
) -> Result<(DmlInput, RingBufferUpdateWrite), ValueError> {
	let UpdateRingBufferNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, ringbuffer) = resolve_update_ringbuffer_target(services, txn, &target)?;
	reject_event_time_assignment("ring buffer", &namespace, &ringbuffer.name, &ringbuffer.time, &input)?;
	let shape = services.catalog.get_or_create_ringbuffer_shape(txn, &ringbuffer)?;
	let target_data = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context =
		build_update_ringbuffer_query_context(services, &target_data, &params, symbols, caller, statement, io);

	let fragments = InputFragments::of(&input);
	let input_node = compile_update_ringbuffer_input(*input, txn, &context)?;
	let input = DmlInput::new(input_node, context.clone());
	let write = RingBufferUpdateWrite {
		namespace,
		ringbuffer,
		shape,
		context,
		fragments,
		returning,
		caller,
	};
	Ok((input, write))
}

impl RingBufferUpdateWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = RingBufferTarget {
			namespace: &self.namespace,
			ringbuffer: &self.ringbuffer,
		};
		let update = UpdateInput {
			services,
			symbols,
			target: &target_data,
			shape: &self.shape,
			context: &self.context,
			fragments: &self.fragments,
			layout,
			rows,
		};
		let updated = update.run(txn)?;
		let updated_count = updated.row_numbers.len();

		let Some(returning_plan) = &self.returning else {
			return update_ringbuffer_result(&target_data, updated_count);
		};
		let (posts, pres) = updated.into_images(&self.shape);
		let pre = PreImage::Stored(pres);
		let images = image_rows(&services.catalog, txn, &self.shape, &self.ringbuffer.columns, posts, pre)?;
		let transaction_context = txn.context();
		let statement = transaction_context.statement;
		run_returning(services, txn, symbols, returning_plan, images, self.caller, &statement)
	}
}

struct UpdateInput<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
	target: &'a RingBufferTarget<'a>,
	shape: &'a RowShape,
	context: &'a QueryContext,
	fragments: &'a InputFragments,
	layout: &'a RowLayout,
	rows: &'a [Row],
}

struct StoredRows {
	row_numbers: Vec<RowNumber>,
	partitions: Vec<Option<Partition>>,
	bytes: Vec<EncodedBytes>,
}

#[derive(Default)]
struct UpdatedRows {
	row_numbers: Vec<RowNumber>,
	posts: Vec<EncodedBytes>,
	pres: Vec<EncodedBytes>,
}

impl UpdateInput<'_> {
	fn run(&self, transaction: &mut Transaction<'_>) -> Result<UpdatedRows, ValueError> {
		let untouched = UpdatedRows::default();
		if self.rows.is_empty() {
			return Ok(untouched);
		}
		let compiled = self.compile_policies(transaction)?;
		self.refuse_unknown_columns()?;
		let stored = self.read_stored_rows(transaction)?;
		self.enforce_stored_policies(transaction, &compiled, &stored)?;
		let mut cast = self.cast_rows(transaction)?;
		let slots = input_slots(self.layout, &self.target.ringbuffer.columns);
		keep_stored_values(
			&mut cast,
			&slots,
			&self.target.ringbuffer.columns,
			stored.bytes.iter().map(|bytes| Some((bytes, self.shape))),
		)?;
		let rows = self.encode_rows(transaction, &cast, &stored)?;
		self.enforce_new_policies(transaction, &compiled, &stored, &rows)?;
		let partitions = stored.list_partitions();
		let posts = transaction.update_ringbuffer(
			self.target.ringbuffer,
			&partitions,
			&stored.row_numbers,
			&rows,
			&stored.bytes,
		)?;
		let updated = UpdatedRows {
			row_numbers: stored.row_numbers,
			posts,
			pres: stored.bytes,
		};
		Ok(updated)
	}

	fn compile_policies(
		&self,
		transaction: &mut Transaction<'_>,
	) -> Result<Option<CompiledWritePolicies>, ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.ringbuffer.name,
			DataOp::Update,
			PolicyTargetType::RingBuffer,
		)
	}

	fn enforce_new_policies(
		&self,
		transaction: &mut Transaction<'_>,
		compiled: &Option<CompiledWritePolicies>,
		stored: &StoredRows,
		rows: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let Some(compiled) = compiled else {
			return Ok(());
		};
		let news = same_shape_images(self.shape, stored.row_numbers.iter().copied().zip(rows.iter().cloned()));
		let images = image_rows(
			&self.services.catalog,
			transaction,
			self.shape,
			&self.target.ringbuffer.columns,
			news,
			PreImage::Omitted,
		)?;
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let policies = evaluator.bind_rows(compiled, &images.layout, transaction.identity(), false);
		for row in &images.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		let columns = &self.target.ringbuffer.columns;
		if let Some(unknown) = unknown_column(self.layout, |name| columns.iter().any(|c| c.name == name)) {
			return_error!(column_not_found(self.fragments.column(unknown)));
		}
		Ok(())
	}

	fn read_stored_rows(&self, transaction: &mut Transaction<'_>) -> Result<StoredRows, ValueError> {
		let address = RowAddress::of(self.layout);
		if !address.has_row_number() {
			return_error!(engine::missing_row_number_column());
		}
		let mut row_numbers = Vec::with_capacity(self.rows.len());
		let mut partitions = Vec::with_capacity(self.rows.len());
		for row in self.rows {
			row_numbers.push(address.row_number(row)?);
			partitions.push(address.partition(row)?);
		}
		let keys: Vec<TaggedKey> = row_numbers
			.iter()
			.zip(&partitions)
			.map(|(&row_number, partition)| {
				ringbuffer_key(self.target.ringbuffer, partition.clone(), row_number)
			})
			.collect();
		let bytes: Vec<EncodedBytes> = transaction
			.get(&keys)?
			.into_iter()
			.map(|row| row.expect("bytes must exist for update").bytes)
			.collect();
		Ok(StoredRows {
			row_numbers,
			partitions,
			bytes,
		})
	}

	fn enforce_stored_policies(
		&self,
		transaction: &mut Transaction<'_>,
		compiled: &Option<CompiledWritePolicies>,
		stored: &StoredRows,
	) -> Result<(), ValueError> {
		let Some(compiled) = compiled.as_ref().filter(|compiled| compiled.reads_row()) else {
			return Ok(());
		};
		let olds = same_shape_images(
			self.shape,
			stored.row_numbers.iter().copied().zip(stored.bytes.iter().cloned()),
		);
		let images = image_rows(
			&self.services.catalog,
			transaction,
			self.shape,
			&self.target.ringbuffer.columns,
			olds,
			PreImage::Omitted,
		)?;
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let policies = evaluator.bind_rows(compiled, &images.layout, transaction.identity(), true);
		for row in &images.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn cast_rows(&self, transaction: &mut Transaction<'_>) -> Result<CastRows, ValueError> {
		let catalog = &self.services.catalog;
		let columns = &self.target.ringbuffer.columns;
		let variant_tags = sumtype_variant_tags(catalog, transaction, columns)?;
		let pipeline = ColumnPipeline {
			columns,
			sequences: None,
			series_key: None,
			fragments: self.fragments,
			context: self.context,
			variant_tags: &variant_tags,
			keeps_stored: true,
		};
		let slots = input_slots(self.layout, columns);
		let mut cast = CastRows::default();
		for row in self.rows {
			pipeline.cast_row(row, &slots, &mut cast)?;
		}
		intern_dictionary_columns(catalog, transaction, columns, pipeline.series_key, &mut cast)?;
		Ok(cast)
	}

	fn encode_rows(
		&self,
		transaction: &mut Transaction<'_>,
		cast: &CastRows,
		stored: &StoredRows,
	) -> Result<Vec<EncodedBytes>, ValueError> {
		let ringbuffer = self.target.ringbuffer;
		let times = RowTime::new(&ringbuffer.name, &ringbuffer.time, self.shape);
		let new_partitions = row_partitions(
			&self.services.catalog,
			transaction,
			&ringbuffer.columns,
			&ringbuffer.partition_by,
			cast.rows(),
		)?
		.rows;
		let mut rows = Vec::with_capacity(stored.bytes.len());
		for (index, bytes) in stored.bytes.iter().enumerate() {
			let mut builder = self.shape.allocate_ringbuffer();
			cast.write(self.shape, index, &mut builder)?;
			let old_row = EncodedRingBufferRow::view(bytes);
			builder.set_sequence(old_row.sequence());
			let Some(previous) = old_row.time() else {
				return internal_err!(
					"stored row {} of {} has no #time",
					stored.row_numbers[index],
					ringbuffer.name
				);
			};
			builder.set_time(times.updated(builder.as_slice(), previous)?);
			if !ringbuffer.partition_by.is_empty()
				&& Some(new_partitions[index].clone()) != stored.partitions[index]
			{
				return Err(PartitionError::ImmutablePartitionColumn {
					object: ObjectId::ringbuffer(ringbuffer.id),
				}
				.into());
			}
			rows.push(builder.freeze_bytes());
		}
		Ok(rows)
	}
}

impl StoredRows {
	fn list_partitions(&self) -> Vec<Partition> {
		self.partitions.iter().flatten().cloned().collect()
	}
}

impl UpdatedRows {
	fn into_images(self, shape: &RowShape) -> (Vec<Image>, Vec<Image>) {
		let posts = same_shape_images(shape, self.row_numbers.iter().copied().zip(self.posts));
		let pres = same_shape_images(shape, self.row_numbers.iter().copied().zip(self.pres));
		(posts, pres)
	}
}

#[inline]
fn resolve_update_ringbuffer_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedRingBuffer,
) -> Result<(Namespace, RingBuffer), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let ringbuffer_name = target.name();
	let Some(ringbuffer) = services.catalog.find_ringbuffer_by_name(txn, namespace.id(), ringbuffer_name)? else {
		let fragment = Fragment::internal(target.name());
		return_error!(ringbuffer_not_found(fragment.clone(), namespace_name, ringbuffer_name));
	};
	Ok((namespace, ringbuffer))
}

#[inline]
fn build_update_ringbuffer_query_context(
	services: &Arc<Services>,
	target: &RingBufferTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
	io: Option<IoSlot>,
) -> QueryContext {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let rb_ident = Fragment::internal(target.ringbuffer.name.clone());
	let resolved_rb = ResolvedRingBuffer::new(rb_ident, resolved_namespace, target.ringbuffer.clone());
	QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::RingBuffer(resolved_rb)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
		io,
		returning: None,
	}
}

#[inline]
fn compile_update_ringbuffer_input(
	input: QueryPlan,
	transaction: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input, transaction, Arc::new(context.clone()))
}

#[inline]
fn update_ringbuffer_result(target: &RingBufferTarget<'_>, updated: usize) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "ringbuffer", "updated"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.ringbuffer.name.clone()),
			Value::Uint64(updated as u64),
		]],
	)
}
