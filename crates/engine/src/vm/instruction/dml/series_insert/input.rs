// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::RowLayout,
	series::EncodedSeriesRowBuilder,
	shape::RowShape,
	view::{Row, RowSlot},
};
use reifydb_core::{
	error::diagnostic::query::column_not_found,
	interface::catalog::{
		object::ObjectId,
		policy::{DataOp, PolicyTargetType},
		series::SeriesPartitionMetadata,
		sumtype::SumType,
	},
	key::any::TaggedKey,
	value::write::check_digest_write_type,
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	return_error,
	value::{Value, partition::Partition, row_number::RowNumber, value_type::type_spec::TypeSpec},
};

use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	vm::{
		instruction::dml::{
			columns::{CastRows, ColumnPipeline, input_slots, intern_dictionary_columns},
			context::SeriesTarget,
			input::unknown_column,
			series_insert::{
				keys::{
					assign_series_keys, generate_partition_keys, generate_series_key,
					series_key_partitioned, series_row_partitions,
				},
				metadata::{track_series_insert_flow_change, write_inserted_series_metadata},
				variant_tag::VariantTags,
			},
			time::RowTime,
		},
		services::Services,
	},
};

pub(crate) struct SeriesInput<'a> {
	pub(crate) services: &'a Arc<Services>,
	pub(crate) symbols: &'a SymbolTable,
	pub(crate) target: &'a SeriesTarget<'a>,
	pub(crate) tag: &'a Option<SumType>,
	pub(crate) shape: &'a RowShape,
	pub(crate) pipeline: ColumnPipeline<'a>,
	pub(crate) layout: &'a RowLayout,
	pub(crate) rows: &'a [Row],
	pub(crate) wants_diff: bool,
}

#[derive(Default)]
pub(crate) struct CastSeriesRows {
	cast: CastRows,
	tags: Vec<Option<u8>>,
}

struct SeriesRowKeys {
	given: Vec<Option<u64>>,
	partitions: Vec<Partition>,
}

#[derive(Default)]
pub(crate) struct PreparedSeriesRows {
	pub(crate) keys: Vec<u64>,
	pub(crate) storage: Vec<TaggedKey>,
	pub(crate) row_numbers: Vec<RowNumber>,
	pub(crate) partitions: Vec<Partition>,
	pub(crate) metadata: HashMap<Partition, SeriesPartitionMetadata>,
	pub(crate) inserted_keys: HashMap<Partition, Vec<u64>>,
	pub(crate) builders: Vec<EncodedSeriesRowBuilder>,
}

impl SeriesInput<'_> {
	pub(crate) fn cast_input(&self, transaction: &mut Transaction<'_>) -> Result<CastSeriesRows, ValueError> {
		let mut input = self.check_and_cast(transaction)?;
		let catalog = &self.services.catalog;
		let pipeline = &self.pipeline;
		intern_dictionary_columns(
			catalog,
			transaction,
			pipeline.columns,
			pipeline.series_key,
			&mut input.cast,
		)?;
		Ok(input)
	}

	fn check_and_cast(&self, transaction: &mut Transaction<'_>) -> Result<CastSeriesRows, ValueError> {
		let empty = CastSeriesRows::default();
		if self.rows.is_empty() {
			return Ok(empty);
		}
		self.enforce_policies(transaction)?;
		self.refuse_unknown_columns()?;
		let slots = input_slots(self.layout, self.pipeline.columns);
		self.check_digest_types(&slots)?;
		self.cast_rows(&slots)
	}

	fn enforce_policies(&self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let compiled = evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.series.name,
			DataOp::Insert,
			PolicyTargetType::Series,
		)?;
		let Some(compiled) = &compiled else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(compiled, self.layout, transaction.identity(), false);
		for row in self.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		let columns = self.pipeline.columns;
		if let Some(unknown) = unknown_column(self.layout, |name| {
			columns.iter().any(|column| column.name == name) || (self.tag.is_some() && name == "tag")
		}) {
			return_error!(column_not_found(self.pipeline.fragments.column(unknown)));
		}
		Ok(())
	}

	fn check_digest_types(&self, slots: &[Option<RowSlot>]) -> Result<(), ValueError> {
		for (column, slot) in self.pipeline.columns.iter().zip(slots) {
			let Some(slot) = slot else {
				continue;
			};
			let Some(input_column) = self.layout.columns().iter().find(|input| input.slot == *slot) else {
				continue;
			};
			if self.rows.iter().any(|row| !matches!(row.value(*slot), Value::None { .. })) {
				check_digest_write_type(
					&input_column.field_type.value_type,
					&TypeSpec {
						value_type: column.constraint.get_type(),
						optional: column.constraint.is_optional(),
					},
					|| Fragment::internal(&column.name),
				)?;
			}
		}
		Ok(())
	}

	fn cast_rows(&self, slots: &[Option<RowSlot>]) -> Result<CastSeriesRows, ValueError> {
		let tag_slot = match self.tag {
			Some(_) => {
				self.layout.user_columns().find(|column| column.name == "tag").map(|column| column.slot)
			}
			None => None,
		};
		let mut resolver = self.tag.as_ref().map(VariantTags::new);
		let mut cast = CastRows::default();
		let mut tags = Vec::with_capacity(self.rows.len());
		for row in self.rows {
			self.pipeline.cast_row(row, slots, &mut cast)?;
			tags.push(match (&mut resolver, tag_slot) {
				(Some(resolver), Some(slot)) => Some(resolver.tag(row.value(slot))?),
				(Some(_), None) => Some(0),
				(None, _) => None,
			});
		}
		Ok(CastSeriesRows {
			cast,
			tags,
		})
	}

	pub(crate) fn prepare(
		&self,
		transaction: &mut Transaction<'_>,
		input: &CastSeriesRows,
	) -> Result<PreparedSeriesRows, ValueError> {
		let empty = PreparedSeriesRows::default();
		if input.cast.is_empty() {
			return Ok(empty);
		}
		let keys = self.resolve_keys(transaction, &input.cast)?;
		let mut prepared = self.assign_keys(transaction, input, keys)?;
		let builders = self.build_rows(&input.cast, &prepared.keys)?;
		prepared.builders = builders;
		Ok(prepared)
	}

	fn resolve_keys(
		&self,
		transaction: &mut Transaction<'_>,
		cast: &CastRows,
	) -> Result<SeriesRowKeys, ValueError> {
		let series = self.target.series;
		let key_index = series.columns.iter().position(|column| column.name == series.key.column());
		let mut given: Vec<Option<u64>> = (0..cast.len())
			.map(|row| match key_index {
				Some(index) => series.key.key_to_u64(cast.value(row, index).clone()),
				None => None,
			})
			.collect();
		let mut partition_keys: Option<Vec<u64>> = None;
		if series_key_partitioned(series) {
			generate_partition_keys(self.services, series, &mut given)?;
			partition_keys = given.iter().cloned().collect();
		}
		let batch = series_row_partitions(
			&self.services.catalog,
			transaction,
			series,
			cast,
			partition_keys.as_deref(),
		)?;
		let object = ObjectId::Series(series.id);
		resolve_partitions(transaction, object, &batch.distinct, &mut HashSet::new())?;
		Ok(SeriesRowKeys {
			given,
			partitions: batch.rows,
		})
	}

	fn assign_keys(
		&self,
		transaction: &mut Transaction<'_>,
		input: &CastSeriesRows,
		row_keys: SeriesRowKeys,
	) -> Result<PreparedSeriesRows, ValueError> {
		let series = self.target.series;
		let mut metadata = HashMap::new();
		let assigned = assign_series_keys(
			&self.services.catalog,
			transaction,
			series,
			&row_keys.partitions,
			row_keys.given,
			&input.tags,
			&mut metadata,
			|metadata| generate_series_key(self.services, series, metadata),
		)?;
		let mut inserted_keys: HashMap<Partition, Vec<u64>> = HashMap::new();
		for (row, &key) in assigned.keys.iter().enumerate() {
			let partition = row_keys.partitions.get(row).cloned().unwrap_or_default();
			inserted_keys.entry(partition).or_default().push(key);
		}
		Ok(PreparedSeriesRows {
			keys: assigned.keys,
			storage: assigned.storage,
			row_numbers: assigned.row_numbers,
			partitions: row_keys.partitions,
			metadata,
			inserted_keys,
			builders: Vec::new(),
		})
	}

	fn build_rows(&self, cast: &CastRows, keys: &[u64]) -> Result<Vec<EncodedSeriesRowBuilder>, ValueError> {
		let series = self.target.series;
		let key_index = series.columns.iter().position(|column| column.name == series.key.column());
		let now = self.services.runtime_context.clock.now();
		let times = RowTime::new(&series.name, &series.time, self.shape);
		let mut builders = Vec::with_capacity(keys.len());
		for (row, &key) in keys.iter().enumerate() {
			let mut values = Vec::with_capacity(series.columns.len());
			values.push(series.key_from_u64(key));
			values.extend(cast
				.row(row)
				.iter()
				.enumerate()
				.filter(|(index, _)| Some(*index) != key_index)
				.map(|(_, value)| value.clone()));
			let mut builder = self.shape.allocate_series();
			self.shape.set_values(&mut builder, &values)?;
			builder.set_timestamps(now, now);
			if let Some(time) = times.inserted(&builder, now)? {
				builder.set_time(time);
			}
			builders.push(builder);
		}
		Ok(builders)
	}

	pub(crate) fn track_written(
		&self,
		transaction: &mut Transaction<'_>,
		row_numbers: &[RowNumber],
		written: &[EncodedBytes],
	) {
		if written.is_empty() {
			return;
		}
		let series = self.target.series;
		transaction.touch_flow_object(ObjectId::series(series.id));
		if self.wants_diff {
			track_series_insert_flow_change(transaction, series, self.shape, row_numbers, written);
		}
	}

	pub(crate) fn write_metadata(
		&self,
		transaction: &mut Transaction<'_>,
		metadata: HashMap<Partition, SeriesPartitionMetadata>,
		mut inserted_keys: HashMap<Partition, Vec<u64>>,
	) -> Result<(), ValueError> {
		let series = self.target.series;
		let now = self.services.runtime_context.clock.now();
		let updates: Vec<(Partition, SeriesPartitionMetadata, Vec<u64>)> = metadata
			.into_iter()
			.map(|(partition, metadata)| {
				let keys = inserted_keys.remove(&partition).unwrap_or_default();
				(partition, metadata, keys)
			})
			.collect();
		let numbered_by_partition = series.partition_by.is_empty();
		write_inserted_series_metadata(
			&self.services.catalog,
			transaction,
			series,
			updates,
			now,
			numbered_by_partition,
		)
	}
}
