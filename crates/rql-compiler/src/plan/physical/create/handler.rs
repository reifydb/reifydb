// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	error::diagnostic::catalog::sumtype_variant_not_found,
	interface::catalog::{
		procedure::{RqlTrigger, RunAs},
		sumtype::SumTypeKind,
	},
};
use reifydb_rql_plan::nodes::create::CreateProcedureNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error, value::sumtype::VariantRef};

use crate::{
	error::RqlError,
	plan::{
		logical,
		physical::{Compiler, PhysicalPlan},
	},
};

impl Compiler {
	pub(crate) fn compile_create_handler(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateProcedureNode,
	) -> Result<PhysicalPlan, ValueError> {
		let on_event = create.on_event.expect("handler must have on_event");
		let on_variant = create.on_variant.expect("handler must have on_variant");

		let handler_ns_segments: Vec<&str> = create.procedure.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &handler_ns_segments)? else {
			let ns_fragment = if let Some(n) = create.procedure.namespace.first() {
				let interned = n.to_owned();
				interned.with_text(handler_ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: handler_ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let event_ns_segments: Vec<&str> = if on_event.namespace.is_empty() {
			handler_ns_segments.clone()
		} else {
			on_event.namespace.iter().map(|n| n.text()).collect()
		};
		let Some(event_ns_def) = self.catalog.find_namespace_by_segments(rx, &event_ns_segments)? else {
			let ns_fragment = Fragment::internal(event_ns_segments.join("::"));
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: event_ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let event_name = on_event.name.text();
		let Some(sumtype) = self.catalog.find_sumtype_by_name(rx, event_ns_def.id(), event_name)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Event,
				namespace: event_ns_segments.join("::"),
				name: event_name.to_string(),
				fragment: Fragment::internal(event_name),
			}
			.into());
		};

		if sumtype.kind != SumTypeKind::Event {
			return Err(RqlError::EnumIsNotEvent {
				namespace: event_ns_segments.join("::"),
				name: event_name.to_string(),
				fragment: on_event.name.to_owned(),
			}
			.into());
		}

		let variant_name = on_variant.text().to_lowercase();
		let Some(variant) = sumtype.variants.iter().find(|v| v.name == variant_name) else {
			return_error!(sumtype_variant_not_found(on_variant, event_name));
		};

		Ok(PhysicalPlan::CreateProcedure(CreateProcedureNode {
			namespace,
			name: create.procedure.name.to_owned(),
			params: vec![],
			body_source: create.body_source,
			trigger: RqlTrigger::Event {
				variant: VariantRef {
					sumtype_id: sumtype.id,
					variant_tag: variant.tag,
				},
			},
			is_test: false,
			run_as: RunAs::Caller,
		}))
	}
}
