// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_rql_syntax::{
	ast::ast::{
		create_object::AstPartitionColumn,
		create_view::{AstCreateTransactionalView, AstViewStorageKind},
	},
	bump::BumpVec,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{
	Compiler, LogicalPlan,
	create::{node::CreateTransactionalViewNode, reject_unsupported_partition_columns, reject_value_mode_on_queue},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_transactional_view(
		&self,
		ast: AstCreateTransactionalView<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let view_ns_segments: Vec<&str> = ast.view.namespace.iter().map(|n| n.text()).collect();
		let columns = self.compile_view_columns(ast.columns, &view_ns_segments, tx)?;

		let partition_by: &[AstPartitionColumn] = match &ast.storage_kind {
			AstViewStorageKind::Table {
				partition_by,
			} => partition_by,
			AstViewStorageKind::RingBuffer {
				partition_by,
				..
			} => partition_by,
			AstViewStorageKind::Series {
				partition_by,
				..
			} => partition_by,
			AstViewStorageKind::Queue {
				partition_by,
				..
			} => {
				reject_value_mode_on_queue(partition_by)?;
				partition_by
			}
		};

		for pb_col in partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.name.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: view_ns_segments.join("::"),
					name: pb_col.name.clone(),
					fragment: Fragment::internal(pb_col.name.as_str()),
				}
				.into());
			}
		}
		reject_unsupported_partition_columns(
			columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
			partition_by,
		)?;

		let view = ast.view;

		let with = if let Some(as_statement) = ast.as_clause {
			self.compile(as_statement, tx)?
		} else {
			BumpVec::new_in(self.bump)
		};

		let (ttl, persistent) = match ast.settings {
			Some(settings) => (
				settings.ttl.map(Self::compile_ttl).transpose()?,
				settings.persistent.is_none_or(|p| p.value),
			),
			None => (None, true),
		};

		Ok(LogicalPlan::CreateTransactionalView(CreateTransactionalViewNode {
			view,
			if_not_exists: false,
			columns,
			as_clause: with,
			storage_kind: crate::plan::logical::syntax::view_storage_kind(ast.storage_kind),
			ttl,
			persistent,
		}))
	}
}
