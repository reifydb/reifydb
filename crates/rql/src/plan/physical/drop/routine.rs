// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::catalog::{
	handler_not_found, namespace_not_found, procedure_not_found, test_not_found,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	nodes,
	plan::{
		logical,
		physical::{Compiler, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_drop_procedure(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropProcedureNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.procedure.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.procedure.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let procedure_name = self.interner.intern_fragment(&drop.procedure.name);
		let ns_fragment = if let Some(n) = drop.procedure.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_procedure_by_name(rx, namespace.id(), drop.procedure.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropProcedure(nodes::drop::DropProcedureNode {
				namespace_name: ns_fragment,
				procedure_name,
				procedure_id: Some(def.id()),
				if_exists: drop.if_exists,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropProcedure(nodes::drop::DropProcedureNode {
				namespace_name: ns_fragment,
				procedure_name,
				procedure_id: None,
				if_exists: true,
			})),
			None => {
				return_error!(procedure_not_found(
					procedure_name,
					namespace.name(),
					drop.procedure.name.text()
				));
			}
		}
	}

	pub(crate) fn compile_drop_handler(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropHandlerNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.handler.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.handler.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let handler_name = self.interner.intern_fragment(&drop.handler.name);
		let ns_fragment = if let Some(n) = drop.handler.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		let procedure_opt =
			self.catalog.find_procedure_by_name(rx, namespace.id(), drop.handler.name.text())?;
		let handler_opt = self.catalog.find_handler_by_name(rx, namespace.id(), drop.handler.name.text())?;

		match (procedure_opt, handler_opt) {
			(procedure, handler) if procedure.is_some() || handler.is_some() => {
				Ok(PhysicalPlan::DropHandler(nodes::drop::DropHandlerNode {
					namespace_name: ns_fragment,
					handler_name,
					procedure_id: procedure.map(|p| p.id()),
					handler_id: handler.map(|h| h.id),
					if_exists: drop.if_exists,
				}))
			}
			_ if drop.if_exists => Ok(PhysicalPlan::DropHandler(nodes::drop::DropHandlerNode {
				namespace_name: ns_fragment,
				handler_name,
				procedure_id: None,
				handler_id: None,
				if_exists: true,
			})),
			_ => {
				return_error!(handler_not_found(
					handler_name,
					namespace.name(),
					drop.handler.name.text()
				));
			}
		}
	}

	pub(crate) fn compile_drop_test(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropTestNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.test.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.test.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let test_name = self.interner.intern_fragment(&drop.test.name);
		let ns_fragment = if let Some(n) = drop.test.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_test_by_name(rx, namespace.id(), drop.test.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropTest(nodes::drop::DropTestNode {
				namespace_name: ns_fragment,
				test_name,
				test_id: Some(def.id),
				if_exists: drop.if_exists,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropTest(nodes::drop::DropTestNode {
				namespace_name: ns_fragment,
				test_name,
				test_id: None,
				if_exists: true,
			})),
			None => {
				return_error!(test_not_found(test_name, namespace.name(), drop.test.name.text()));
			}
		}
	}
}
