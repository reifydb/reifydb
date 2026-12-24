// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	flow::dag::FlowDag,
	interface::{
		catalog::{
			id::object::{NamespaceId, TableId, ViewId},
			namespace::Namespace,
			object::ObjectId,
			sumtype::SumType,
			table::Table,
			view::View,
		},
		change::Diff,
	},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, sumtype::SumTypeId},
};

pub trait Changes {
	fn cursor(&self) -> usize;

	fn entries_from(&self, at: usize) -> &[(ObjectId, Diff)];

	fn set_cursor(&mut self, at: usize);
}

pub trait Lookup {
	fn transactional_flows(&mut self) -> Result<Vec<FlowDag>, ValueError>;

	fn view(&mut self, id: ViewId) -> Result<View, ValueError>;

	fn view_shape(&mut self, view: &View) -> Result<RegisteredRowShape, ValueError>;

	fn namespace(&mut self, id: NamespaceId) -> Result<Namespace, ValueError>;

	fn table(&mut self, id: TableId) -> Result<Table, ValueError>;

	fn sumtype(&mut self, id: SumTypeId) -> Result<SumType, ValueError>;
}

pub trait ClockNow {
	fn now(&self) -> DateTime;
}
