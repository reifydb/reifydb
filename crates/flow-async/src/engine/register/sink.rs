// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::{
	first_input,
	sink::{
		dictionaries::{OmittedDictionary, check_dictionary_columns},
		enums::check_enum_columns,
		table::TableSink,
	},
};
use reifydb_model::{
	flow::dag::FlowDag,
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::object::ViewId,
			object::ObjectId,
			series::SeriesKey,
			storage::StorageId,
			view::View,
		},
		resolved::view::ResolvedView,
	},
	internal_err,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	engine::FlowEngineInner,
	operator::sink::{
		BoxedDurableSink,
		queue_view::SinkQueueViewOperator,
		ringbuffer_view::SinkRingBufferViewOperator,
		row_ttl::{
			RowTtl,
			source::{AddressKind, KeySource},
		},
		series_view::SinkSeriesViewOperator,
		view::SinkTableViewOperator,
	},
};

impl FlowEngineInner {
	#[inline]
	pub(crate) fn add_sink_table_view(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		view: ViewId,
	) -> Result<(), ValueError> {
		let input_layout = self.parent_layout(flow.id, first_input(inputs)?)?;
		self.add_sink(flow.id, operator_id, ObjectId::view(*view));
		let resolved = self.resolve_sink_view(txn, flow.id, view, input_layout.as_ref())?;
		let shape = self.catalog.find_view_shape(&mut txn.reborrow(), resolved.def())?;
		let sink = TableSink::new(
			operator_id,
			resolved.def().clone(),
			resolved.fully_qualified_name(),
			shape,
			self.runtime_context.clone(),
		)
		.with_input_layout(input_layout);
		let partitioned = !resolved.def().partition_by().is_empty();
		let kind = if resolved.def().sort().is_empty() {
			AddressKind::Row
		} else {
			AddressKind::Sorted
		};
		let boxed: BoxedDurableSink = match self.row_ttl(txn, view, operator_id, kind, partitioned)? {
			Some(row_ttl) => Box::new(SinkTableViewOperator::new(sink, row_ttl)),
			None => Box::new(sink),
		};
		self.durable_sinks.insert((flow.id, operator_id), boxed);
		Ok(())
	}

	fn resolve_sink_view(
		&self,
		txn: &mut Transaction<'_>,
		flow: FlowId,
		view: ViewId,
		input: Option<&RowLayout>,
	) -> Result<ResolvedView, ValueError> {
		let resolved = self.catalog.resolve_view(&mut txn.reborrow(), view)?;
		let columns = resolved.def().columns();
		check_enum_columns(&resolved.fully_qualified_name(), columns, input, |id| {
			self.catalog.enum_name(&mut txn.reborrow(), id)
		})?;
		check_dictionary_columns(
			&resolved.fully_qualified_name(),
			columns,
			input,
			&self.omitted_dictionaries(flow),
		)?;
		Ok(resolved)
	}

	fn omitted_dictionaries(&self, flow: FlowId) -> Vec<OmittedDictionary> {
		self.operators
			.iter()
			.filter(|((owner, _), _)| *owner == flow)
			.flat_map(|(_, operator)| operator.omitted_dictionaries())
			.collect()
	}

	fn row_ttl(
		&self,
		txn: &mut Transaction<'_>,
		view: ViewId,
		operator_id: OperatorId,
		kind: AddressKind,
		partitioned: bool,
	) -> Result<Option<RowTtl>, ValueError> {
		let Some(ttl) = self
			.catalog
			.find_row_settings(&mut txn.reborrow(), StorageId::View(view))?
			.and_then(|settings| settings.ttl)
		else {
			return Ok(None);
		};
		let eviction = self.catalog.find_ttl_eviction(&mut txn.reborrow(), StorageId::View(view))?;
		let keys = KeySource {
			storage: StorageId::View(view),
			kind,
			partitioned,
		};
		Ok(Some(RowTtl::new(operator_id, view, ttl.duration, eviction, keys)))
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_sink_ringbuffer_view(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		view: ViewId,
		capacity: u64,
	) -> Result<(), ValueError> {
		let input_layout = self.parent_layout(flow.id, first_input(inputs)?)?;
		self.add_sink(flow.id, operator_id, ObjectId::view(*view));
		let resolved = self.resolve_sink_view(txn, flow.id, view, input_layout.as_ref())?;
		let partition_by = resolved.def().partition_by().to_vec();
		let partitioned = !partition_by.is_empty();
		let shape = self.catalog.find_view_shape(&mut txn.reborrow(), resolved.def())?;
		let mut sink = SinkRingBufferViewOperator::new(
			operator_id,
			resolved,
			shape,
			capacity,
			partition_by,
			self.runtime_context.clone(),
		)
		.with_input_layout(input_layout);
		if let Some(row_ttl) = self.row_ttl(txn, view, operator_id, AddressKind::Row, partitioned)? {
			sink = sink.with_row_ttl(row_ttl);
		}
		self.durable_sinks.insert((flow.id, operator_id), Box::new(sink));
		Ok(())
	}

	#[inline]
	pub(crate) fn add_sink_queue_view(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		view: ViewId,
	) -> Result<(), ValueError> {
		let input_layout = self.parent_layout(flow.id, first_input(inputs)?)?;
		self.add_sink(flow.id, operator_id, ObjectId::view(*view));
		let resolved = self.resolve_sink_view(txn, flow.id, view, input_layout.as_ref())?;
		let View::Queue(queue_view) = resolved.def() else {
			return internal_err!("a queue view sink resolved view {} of another storage", view.0);
		};
		let queue = self.catalog.get_queue(&mut txn.reborrow(), queue_view.queue)?;
		let shape = self.catalog.find_queue_shape(&mut txn.reborrow(), &queue)?;
		self.durable_sinks.insert(
			(flow.id, operator_id),
			Box::new(
				SinkQueueViewOperator::new(
					operator_id,
					resolved,
					queue,
					shape,
					self.runtime_context.clone(),
				)?
				.with_input_layout(input_layout),
			),
		);
		Ok(())
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn add_sink_series_view(
		&mut self,
		txn: &mut Transaction<'_>,
		flow: &FlowDag,
		operator_id: OperatorId,
		inputs: &[OperatorId],
		view: ViewId,
		key: SeriesKey,
	) -> Result<(), ValueError> {
		let input_layout = self.parent_layout(flow.id, first_input(inputs)?)?;
		self.add_sink(flow.id, operator_id, ObjectId::view(*view));
		let resolved = self.resolve_sink_view(txn, flow.id, view, input_layout.as_ref())?;
		let partition_by = resolved.def().partition_by().to_vec();
		let row_ttl = self.row_ttl(txn, view, operator_id, AddressKind::Series, !partition_by.is_empty())?;
		let shape = self.catalog.find_view_shape(&mut txn.reborrow(), resolved.def())?;
		let sink = SinkSeriesViewOperator::new(
			operator_id,
			resolved,
			shape,
			key.clone(),
			partition_by,
			self.runtime_context.clone(),
		)
		.with_input_layout(input_layout);
		let boxed: BoxedDurableSink = match row_ttl {
			Some(row_ttl) => Box::new(sink.with_row_ttl(row_ttl)),
			None => Box::new(sink),
		};
		self.durable_sinks.insert((flow.id, operator_id), boxed);
		Ok(())
	}
}
