// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{error::diagnostic::catalog::namespace_not_found, interface::resolved::ResolvedNamespace};
use reifydb_rql_frontend::ast::identifier::MaybeQualifiedColumnObject;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	nodes::create::CreateColumnPropertyNode,
	plan::{
		logical,
		physical::{Compiler, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_column_property(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::CreateColumnPropertyNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let (ns_segments, table_fragment) = match &create.column.object {
			MaybeQualifiedColumnObject::Qualified {
				namespace,
				name,
			} => (
				namespace.iter().map(|n| n.text()).collect::<Vec<&str>>(),
				self.interner.intern_fragment(name),
			),
			_ => (vec![], Fragment::internal("_unknown")),
		};

		let Some(ns) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = match &create.column.object {
				MaybeQualifiedColumnObject::Qualified {
					namespace,
					..
				} => {
					if let Some(n) = namespace.first() {
						let interned = self.interner.intern_fragment(n);
						interned.with_text(ns_segments.join("::"))
					} else {
						Fragment::internal("default")
					}
				}
				_ => Fragment::internal("default"),
			};
			return_error!(namespace_not_found(ns_fragment, &ns_segments.join("::")));
		};

		let namespace_id = match &create.column.object {
			MaybeQualifiedColumnObject::Qualified {
				namespace,
				..
			} => {
				if let Some(n) = namespace.first() {
					let interned = self.interner.intern_fragment(n);
					interned.with_text(ns.name())
				} else {
					Fragment::internal(ns.name())
				}
			}
			_ => Fragment::internal(ns.name()),
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, ns);

		Ok(PhysicalPlan::CreateColumnProperty(CreateColumnPropertyNode {
			namespace: resolved_namespace,
			table: table_fragment,
			column: self.interner.intern_fragment(&create.column.name),
			properties: create.properties,
		}))
	}
}
