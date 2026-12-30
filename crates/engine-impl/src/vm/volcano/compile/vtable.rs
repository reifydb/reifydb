// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, SystemVTableContext, VTableContext};
use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	error::diagnostic::catalog::virtual_table_not_found,
	interface::{catalog::id::object::NamespaceId, resolved::table::ResolvedTableVirtual},
};
use reifydb_rql_plan::nodes::{TableVirtualPushdownContext, TableVirtualScanNode};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, return_error, value::value_type::field::FieldType};

use super::{
	Mode,
	routine_rows::{function_rows, generator_rows},
};
use crate::vm::volcano::{
	generator::GeneratorNode,
	layout::NO_COLUMNS,
	query::{Next, QueryContext, QueryNode},
	scan::vtable::VirtualScanNode,
};

pub(crate) fn compile_virtual_scan(
	node: TableVirtualScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let Some(virtual_table) = resolve_virtual_table(&node.source, &context) else {
		return compile_unknown(&node.source, mode);
	};
	if let Mode::Type(_) = mode {
		return compile_layout(virtual_table.as_ref());
	}
	let virtual_context = build_virtual_context(node.pushdown_context, &context);
	let scan = VirtualScanNode::new(virtual_table, context, virtual_context, rx)?;
	let scan = Box::new(scan);
	Ok(scan)
}

fn resolve_virtual_table(source: &ResolvedTableVirtual, context: &QueryContext) -> Option<Box<dyn BaseVTable>> {
	let namespace = namespace_of(source);
	let table = source.def();
	let user_table = context.services.virtual_table_registry.find_by_name(namespace, &table.name);
	match user_table {
		Some(user_table) => Some(user_table),
		None => compile_builtin_vtable(namespace, &table.name, context),
	}
}

fn namespace_of(source: &ResolvedTableVirtual) -> NamespaceId {
	source.namespace().def().id()
}

fn compile_builtin_vtable(namespace: NamespaceId, name: &str, context: &QueryContext) -> Option<Box<dyn BaseVTable>> {
	let services = &context.services;
	services.catalog.create_system_vtable(
		namespace,
		name,
		&SystemVTableContext {
			ioc: &services.ioc,
			operators: &services.operators,
			functions: &|| function_rows(&services.routines),
			generators: &|| generator_rows(&services.routines),
		},
	)
}

fn compile_unknown(source: &ResolvedTableVirtual, mode: Mode<'_>) -> Result<Box<dyn QueryNode>, ValueError> {
	let namespace = source.namespace().def();
	let table = source.def();
	if !mode.runs() {
		return_error!(virtual_table_not_found(namespace.name(), &table.name));
	}
	Ok(Box::new(UnknownVirtualScanNode {
		namespace: namespace.name().to_string(),
		name: table.name.clone(),
	}))
}

fn compile_layout(virtual_table: &dyn BaseVTable) -> Result<Box<dyn QueryNode>, ValueError> {
	let layout = RowLayout::overlay(virtual_table.vtable().columns.iter().map(|column| {
		(
			column.name.clone(),
			FieldType {
				optional: column.constraint.is_optional(),
				..FieldType::from(column.constraint.get_type())
			},
		)
	}))?;
	Ok(Box::new(GeneratorNode::layout_only(layout)))
}

fn build_virtual_context(pushdown: Option<TableVirtualPushdownContext>, context: &QueryContext) -> VTableContext {
	match pushdown {
		Some(pushdown) => VTableContext::PushDown {
			order_by: pushdown.order_by,
			limit: pushdown.limit,
			params: context.params.clone(),
		},
		None => VTableContext::Basic {
			params: context.params.clone(),
		},
	}
}

struct UnknownVirtualScanNode {
	namespace: String,
	name: String,
}

impl QueryNode for UnknownVirtualScanNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		return_error!(virtual_table_not_found(&self.namespace, &self.name));
	}

	fn describe(&self) -> (&'static str, String) {
		("UnknownVirtualScanNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
