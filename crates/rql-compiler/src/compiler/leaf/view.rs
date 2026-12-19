// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{instruction::Instruction, nodes};
use reifydb_rql_syntax::bump::BumpBox;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{
		InstructionCompiler, instruction::compile_view_storage_kind, materialize::materialize_as_clause_plan,
	},
	plan::physical,
};

impl InstructionCompiler {
	pub(crate) fn compile_create_deferred_view(
		&mut self,
		node: physical::CreateDeferredViewNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::CreateDeferredView(nodes::create::CreateDeferredViewNode {
			namespace: node.namespace,
			view: node.view,
			if_not_exists: node.if_not_exists,
			columns: node.columns,
			as_clause: Box::new(materialize_as_clause_plan(BumpBox::into_inner(node.as_clause))?),
			storage_kind: compile_view_storage_kind(node.storage_kind),
			ttl: node.ttl,
			persistent: node.persistent,
			ttl_eviction: node.ttl_eviction,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_create_deferred_windowed_view_group(
		&mut self,
		node: physical::CreateDeferredWindowedViewGroupNode<'_>,
	) -> Result<(), ValueError> {
		let mut members = Vec::with_capacity(node.members.len());
		for member in node.members {
			members.push(nodes::create::WindowedViewGroupMember {
				namespace: member.namespace,
				view: member.view,
				duration: member.duration,
				ttl: member.ttl,
				persistent: member.persistent,
				ttl_eviction: member.ttl_eviction,
				as_clause: materialize_as_clause_plan(BumpBox::into_inner(member.as_clause))?,
			});
		}
		self.emit(Instruction::CreateDeferredWindowedViewGroup(
			nodes::create::CreateDeferredWindowedViewGroupNode {
				namespace: node.namespace,
				group: node.group,
				columns: node.columns,
				storage_kind: compile_view_storage_kind(node.storage_kind),
				members,
			},
		));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_create_durable_subscription(
		&mut self,
		node: physical::create::durable_subscription::CreateDurableSubscriptionNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::CreateDurableSubscription(nodes::create::CreateDurableSubscriptionNode {
			namespace: node.namespace,
			subscription: node.subscription,
			columns: node.columns,
			as_clause: Box::new(materialize_as_clause_plan(BumpBox::into_inner(node.as_clause))?),
			partition_by: node.partition_by,
			dispatch: node.dispatch,
			done: node.done,
			retry: node.retry,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_create_transactional_view(
		&mut self,
		node: physical::CreateTransactionalViewNode<'_>,
	) -> Result<(), ValueError> {
		self.emit(Instruction::CreateTransactionalView(nodes::create::CreateTransactionalViewNode {
			namespace: node.namespace,
			view: node.view,
			if_not_exists: node.if_not_exists,
			columns: node.columns,
			as_clause: Box::new(materialize_as_clause_plan(BumpBox::into_inner(node.as_clause))?),
			storage_kind: compile_view_storage_kind(node.storage_kind),
			ttl: node.ttl,
			persistent: node.persistent,
		}));
		self.emit_output();
		Ok(())
	}

	pub(crate) fn compile_alter_table(&mut self, node: physical::AlterTableNode<'_>) -> Result<(), ValueError> {
		self.emit(Instruction::AlterTable(nodes::create::AlterTableNode {
			namespace: node.namespace,
			table: node.table,
			action: match node.action {
				physical::AlterTableAction::AddColumn {
					column,
				} => nodes::create::AlterTableAction::AddColumn {
					column,
				},
				physical::AlterTableAction::DropColumn {
					column,
				} => nodes::create::AlterTableAction::DropColumn {
					column,
				},
				physical::AlterTableAction::RenameColumn {
					old_name,
					new_name,
				} => nodes::create::AlterTableAction::RenameColumn {
					old_name,
					new_name,
				},
				physical::AlterTableAction::DropPartition {
					values,
					remove_registry,
				} => nodes::create::AlterTableAction::DropPartition {
					values,
					remove_registry,
				},
			},
		}));
		self.emit_output();
		Ok(())
	}
}
