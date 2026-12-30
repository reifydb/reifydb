// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_plan::logical::{LogicalPlan, create::CreateTransactionalViewNode};
use reifydb_rql_syntax::ast::ast::{
	create_object::AstPartitionColumn,
	create_view::{AstCreateTransactionalView, AstViewStorageKind},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{
	Compiler,
	create::{reject_unsupported_partition_columns, reject_value_mode_on_queue},
	syntax,
};

impl Compiler {
	pub(crate) fn compile_transactional_view(
		&self,
		ast: AstCreateTransactionalView,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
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
			self.compile_flow_body(as_statement, tx)?
		} else {
			Vec::new()
		};

		let ttl = match ast.settings {
			Some(settings) => {
				syntax::eviction_visibility(settings.ttl_eviction.as_ref())?;
				Some(Self::compile_ttl(settings.ttl)?)
			}
			None => None,
		};

		Ok(LogicalPlan::CreateTransactionalView(CreateTransactionalViewNode {
			view,
			if_not_exists: false,
			columns,
			as_clause: with,
			storage_kind: syntax::view_storage_kind(ast.storage_kind),
			ttl,
		}))
	}
}
