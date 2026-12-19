// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::{queue::QueueColumnToCreate, view::ViewColumnToCreate},
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::{ringbuffer::EvictionVisibility, view::QueueView};
use reifydb_rql_plan::nodes::create::CompiledViewStorageKind;
use reifydb_rql_syntax::{
	ast::ast::{
		column::AstColumnToCreate,
		create_view::{AstCreateDeferredView, AstViewStorageKind},
	},
	bump::BumpVec,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{
		Compiler, LogicalPlan,
		create::{
			catalog_partition_by, check_view_partition,
			column::ColumnOwner,
			node::CreateDeferredViewNode,
			queue::{compile_dispatch, compile_done, compile_retry},
		},
		reserved::reject_reserved_column_name,
		syntax,
	},
};

pub(crate) fn queue_view_columns(columns: &[ViewColumnToCreate]) -> Vec<QueueColumnToCreate> {
	columns.iter()
		.map(|column| QueueColumnToCreate {
			name: column.name.clone(),
			fragment: column.fragment.clone(),
			constraint: column.constraint.clone(),
			properties: vec![],
			auto_increment: false,
			dictionary_id: column.dictionary_id,
		})
		.collect()
}

pub(crate) fn change_column() -> ViewColumnToCreate {
	ViewColumnToCreate {
		name: Fragment::internal(QueueView::CHANGE_COLUMN),
		fragment: Fragment::internal(QueueView::CHANGE_COLUMN),
		constraint: TypeConstraint::of(ValueType::Utf8),
		dictionary_id: None,
	}
}

pub(crate) fn source_rownum_column() -> ViewColumnToCreate {
	ViewColumnToCreate {
		name: Fragment::internal(QueueView::SOURCE_ROWNUM_COLUMN),
		fragment: Fragment::internal(QueueView::SOURCE_ROWNUM_COLUMN),
		constraint: TypeConstraint::of(ValueType::Uint64),
		dictionary_id: None,
	}
}

pub(crate) fn reject_reserved_queue_view_columns(
	kind: CatalogObjectKind,
	name: &str,
	columns: &[ViewColumnToCreate],
) -> Result<(), ValueError> {
	if let Some(column) = columns.iter().find(|c| c.name.text() == QueueView::CHANGE_COLUMN) {
		return Err(CatalogError::InvalidDefinition {
			kind,
			name: name.to_string(),
			field: "column change",
			reason: "is reserved on a queue view: the sink writes it on every item".to_string(),
			fragment: column.name.clone(),
		}
		.into());
	}
	if let Some(column) = columns.iter().find(|c| c.name.text() == QueueView::SOURCE_ROWNUM_COLUMN) {
		return Err(CatalogError::InvalidDefinition {
			kind,
			name: name.to_string(),
			field: "column source_rownum",
			reason: "is reserved for the source row number of a durable subscription".to_string(),
			fragment: column.name.clone(),
		}
		.into());
	}
	Ok(())
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_deferred_view(
		&self,
		ast: AstCreateDeferredView<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let view_ns_segments: Vec<&str> = ast.view.namespace.iter().map(|n| n.text()).collect();
		let mut columns = self.compile_view_columns(ast.columns, &view_ns_segments, tx)?;

		check_view_partition(&columns, &ast.storage_kind, &view_ns_segments)?;

		let storage_kind = match ast.queue {
			Some(options) => {
				reject_reserved_queue_view_columns(
					CatalogObjectKind::View,
					ast.view.name.text(),
					&columns,
				)?;
				let queue_columns = queue_view_columns(&columns);
				let partition_by = match ast.storage_kind {
					AstViewStorageKind::Queue {
						partition_by,
						..
					} => partition_by,
					_ => unreachable!("queue options come only from a queue view"),
				};
				columns.push(change_column());
				CompiledViewStorageKind::Queue {
					partition_by: catalog_partition_by(&partition_by),
					dispatch: compile_dispatch(
						&options.dispatch,
						&queue_columns,
						&view_ns_segments,
					)?,
					done: compile_done(options.done.as_ref())?,
					retry: compile_retry(options.retry.as_ref())?,
				}
			}
			None => syntax::view_storage_kind(ast.storage_kind),
		};

		let view = ast.view;

		let with = if let Some(as_statement) = ast.as_clause {
			self.compile(as_statement, tx)?
		} else {
			BumpVec::new_in(self.bump)
		};

		let (ttl, persistent, ttl_eviction) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
				syntax::eviction_visibility(settings.ttl_eviction),
			),
			None => (None, true, EvictionVisibility::Silent),
		};

		Ok(LogicalPlan::CreateDeferredView(CreateDeferredViewNode {
			view,
			if_not_exists: false,
			columns,
			as_clause: with,
			storage_kind,
			ttl,
			persistent,
			ttl_eviction,
		}))
	}

	pub(crate) fn compile_view_columns(
		&self,
		ast_columns: Vec<AstColumnToCreate<'bump>>,
		view_ns_segments: &[&str],
		tx: &mut Transaction<'_>,
	) -> Result<Vec<ViewColumnToCreate>, ValueError> {
		let mut columns: Vec<ViewColumnToCreate> = vec![];
		for col in ast_columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			let constraint = convert_data_type_with_constraints(&col.ty)?;

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);
			let settings =
				self.column_settings(tx, &col, constraint, view_ns_segments, ColumnOwner::View)?;

			columns.push(ViewColumnToCreate {
				name,
				fragment,
				constraint: settings.constraint,
				dictionary_id: settings.dictionary_id,
			});
		}

		Ok(columns)
	}
}
