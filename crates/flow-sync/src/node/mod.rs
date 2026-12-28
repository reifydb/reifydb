// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::{
	operator::{
		append::AppendOperator,
		extend::ExtendOperator,
		filter::FilterOperator,
		map::MapOperator,
		sink::table::TableSink,
		sort::SortOperator,
		source::{SourceOperator, decode_change},
	},
	txn::{Emit, FlowStorageTransaction, Intern},
};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change},
	internal_error,
};
use reifydb_value::error::ValueError;

pub enum Node {
	Source(SourceOperator),
	Filter(FilterOperator),
	Map(MapOperator),
	Extend(ExtendOperator),
	Append(AppendOperator),
	Sort(SortOperator),
	Sink(TableSink),
}

impl Node {
	pub fn id(&self) -> OperatorId {
		match self {
			Node::Source(source) => source.id(),
			Node::Filter(filter) => filter.id(),
			Node::Map(map) => map.id(),
			Node::Extend(extend) => extend.id(),
			Node::Append(append) => append.id(),
			Node::Sort(sort) => sort.id(),
			Node::Sink(sink) => sink.id(),
		}
	}

	pub fn check(&self) -> Result<(), ValueError> {
		match self {
			Node::Filter(filter) => filter.check(),
			Node::Extend(extend) => extend.check_names(),
			Node::Sort(sort) => sort.check_names(),
			_ => Ok(()),
		}
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		match self {
			Node::Source(source) => source.output_layout(),
			Node::Filter(filter) => filter.output_layout(),
			Node::Map(map) => map.output_layout(),
			Node::Extend(extend) => extend.output_layout(),
			Node::Append(append) => append.output_layout(),
			Node::Sort(sort) => sort.output_layout(),
			Node::Sink(_) => Ok(None),
		}
	}

	pub fn apply<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		change: Change,
	) -> Result<Change, ValueError> {
		match self {
			Node::Source(source) => source.apply(change),
			Node::Filter(filter) => filter.apply(txn, change),
			Node::Map(map) => map.apply(txn, change),
			Node::Extend(extend) => extend.apply(txn, change),
			Node::Append(append) => append.apply(change),
			Node::Sort(sort) => Ok(sort.apply(change)),
			Node::Sink(sink) => {
				let version = change.version;
				let changed_at = change.changed_at;
				let layout = sink
					.input_layout()
					.cloned()
					.ok_or_else(|| internal_error!("sink {} has no input layout", sink.id().0))?;
				let (layout, change) = decode_change(txn, &layout, change)?;
				sink.apply(txn, &layout, change)?;
				Ok(Change::from_flow(sink.id(), version, Vec::new(), changed_at))
			}
		}
	}
}

#[cfg(test)]
mod tests;
