// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::sumtype::SumTypeKind;
use reifydb_rql_plan::{error::RqlError, logical, nodes::DispatchNode, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_dispatch(
		&mut self,
		rx: &mut Transaction<'_>,
		dispatch: logical::DispatchNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = dispatch.on_event.namespace.iter().map(|n| n.text()).collect();
		let ns_name: String = if ns_segments.is_empty() {
			"default".to_string()
		} else {
			ns_segments.join("::")
		};
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = Fragment::internal(ns_name.clone());
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: ns_name,
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let event_name = dispatch.on_event.name.text();
		let Some(sumtype) = self.catalog.find_sumtype_by_name(rx, namespace.id(), event_name)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Event,
				namespace: ns_name.clone(),
				name: event_name.to_string(),
				fragment: Fragment::internal(event_name),
			}
			.into());
		};

		if sumtype.kind != SumTypeKind::Event {
			return Err(RqlError::EnumIsNotEvent {
				namespace: ns_name,
				name: event_name.to_string(),
				fragment: dispatch.on_event.name.to_owned(),
			}
			.into());
		}

		let fields = dispatch.fields.into_iter().map(|(name, expr)| (name.text().to_string(), expr)).collect();

		Ok(PhysicalPlan::Dispatch(DispatchNode {
			namespace,
			on_sumtype_id: sumtype.id,
			variant_name: dispatch.variant.text().to_string(),
			fields,
		}))
	}
}
