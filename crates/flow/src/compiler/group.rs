// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{
	common::WindowKind,
	error::diagnostic::flow::flow_sort_must_be_terminal,
	flow::dag::FlowDag,
	interface::catalog::{flow::FlowId, view::View},
	internal_err,
	operator_with::{MemberWith, Windows, WithSpan},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_plan::query::QueryPlan;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::compiler::{
	FlowCompiler,
	validate::{contains_sort, validate_sort_terminal},
};

pub struct GroupMember {
	pub window: WindowKind,
	pub immutable: Option<WithSpan>,
	pub tail: QueryPlan,
	pub view: View,
}

pub fn compile_merged_group_flow(
	catalog: &Catalog,
	routines: &Routines,
	txn: &mut AdminTransaction,
	prefix: QueryPlan,
	window: QueryPlan,
	members: Vec<GroupMember>,
	flow_id: FlowId,
) -> Result<FlowDag, ValueError> {
	let compiler = FlowCompiler::new(catalog.clone(), routines.clone(), flow_id);
	compiler.compile_merged_group(&mut Transaction::Admin(txn), prefix, window, members)
}

impl FlowCompiler {
	pub(crate) fn compile_merged_group(
		mut self,
		txn: &mut Transaction<'_>,
		prefix: QueryPlan,
		mut window: QueryPlan,
		members: Vec<GroupMember>,
	) -> Result<FlowDag, ValueError> {
		if contains_sort(&prefix) {
			return Err(ValueError(Box::new(flow_sort_must_be_terminal())));
		}
		let prefix_node = self.compile_plan(txn, prefix)?;
		self.shared_input = Some(prefix_node);

		let mut member_withs = Vec::with_capacity(members.len());
		for member in &members {
			member_withs.push(MemberWith {
				state: self.next_node_id(txn)?,
				window: member.window.clone(),
				immutable: member.immutable,
			});
		}
		match &mut window {
			QueryPlan::Apply(node) => node.with.windows = Windows::Members(member_withs),
			QueryPlan::Window(node) => node.with.windows = Windows::Members(member_withs),
			other => return internal_err!("a group window node is a {} plan", other.name()),
		}

		self.sink = members.first().map(|member| member.view.clone());
		let window_node = self.compile_plan(txn, window)?;
		self.shared_window = Some(window_node);

		for member in members {
			validate_sort_terminal(&member.tail)?;
			self.sink = Some(member.view.clone());
			let root_node_id = self.compile_plan(txn, member.tail)?;
			self.attach_sink_node(txn, &member.view, &root_node_id)?;
		}
		self.build_validated_flow()
	}
}
