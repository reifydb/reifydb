// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::ringbuffer::RingBufferColumnToCreate,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_model::interface::catalog::ringbuffer::EvictionVisibility;
use reifydb_rql_plan::logical::{LogicalPlan, create::CreateRingBufferNode};
use reifydb_rql_syntax::ast::ast::create_object::AstCreateRingBuffer;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{
	Compiler,
	create::{catalog_partition_by, column::ColumnOwner, reject_unsupported_partition_columns},
	reserved::reject_reserved_column_name,
	syntax,
	time_domain::{TimeDeclaration, resolve_declared_source_time},
};

impl Compiler {
	pub(crate) fn compile_create_ringbuffer(
		&self,
		ast: AstCreateRingBuffer,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let mut columns: Vec<RingBufferColumnToCreate> = vec![];

		let ringbuffer_ns_segments: Vec<&str> = ast.ringbuffer.namespace.iter().map(|n| n.text()).collect();

		for col in ast.columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			let constraint = self.column_constraint(tx, &col.ty)?;

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);
			let settings = self.column_settings(
				tx,
				&col,
				constraint,
				&ringbuffer_ns_segments,
				ColumnOwner::RingBuffer,
			)?;

			columns.push(RingBufferColumnToCreate {
				name,
				fragment,
				constraint: settings.constraint,
				properties: settings.properties,
				auto_increment: settings.auto_increment,
				dictionary_id: settings.dictionary_id,
			});
		}

		let partition_by = catalog_partition_by(&ast.partition_by);

		for pb_col in &ast.partition_by {
			if !columns.iter().any(|c| c.name.text() == pb_col.name.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: ringbuffer_ns_segments.join("::"),
					name: pb_col.name.clone(),
					fragment: Fragment::internal(pb_col.name.as_str()),
				}
				.into());
			}
		}
		reject_unsupported_partition_columns(
			columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
			&ast.partition_by,
		)?;

		let ringbuffer = ast.ringbuffer;
		let durability = syntax::durability(ast.durability.as_ref())?;
		let (ttl, ttl_eviction) = match ast.settings {
			Some(settings) => (
				Some(Self::compile_ttl(settings.ttl)?),
				syntax::eviction_visibility(settings.ttl_eviction.as_ref())?,
			),
			None => (None, EvictionVisibility::Silent),
		};

		let time = resolve_declared_source_time(
			&TimeDeclaration::from(&ast.time_declaration),
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type(), c.dictionary_id.is_some())),
		)?;

		Ok(LogicalPlan::CreateRingBuffer(CreateRingBufferNode {
			ringbuffer,
			if_not_exists: false,
			columns,
			capacity: ast.capacity,
			partition_by,
			ttl,
			durability,
			ttl_eviction,
			time,
		}))
	}
}
