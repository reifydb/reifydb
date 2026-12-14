// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
	store::column::list::ColumnInfo,
};
use reifydb_core::{
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::{
		flow::Flow,
		id::{
			object::{NamespaceId, TableId},
			routine::ProcedureId,
		},
		relationship::Relationship,
		series::Series,
	},
	key::flow::FlowKey,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::SumTypeId};

pub(crate) struct Target<'a> {
	pub kind: CatalogObjectKind,
	pub namespace: &'a str,
	pub name: Option<&'a Fragment>,
	pub fragment: &'a Fragment,
}

pub(crate) struct Connection<'a> {
	pub owner: NamespaceId,
	pub namespace: NamespaceId,
	pub name: &'a str,
}

pub(crate) struct EventUse {
	pub owner: NamespaceId,
	pub sumtype: SumTypeId,
}

pub(crate) struct ProcedureUse {
	pub owner: NamespaceId,
	pub procedure: ProcedureId,
}

pub(crate) fn refuse_if_in_use(target: Target<'_>, dependents: Vec<String>) -> Result<(), ValueError> {
	if dependents.is_empty() {
		return Ok(());
	}
	Err(CatalogError::InUse {
		kind: target.kind,
		namespace: target.namespace.to_string(),
		name: target.name.map(|name| name.text().to_string()),
		dependents: dependents.join(", "),
		fragment: target.fragment.clone(),
	}
	.into())
}

fn describe(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	kind: CatalogObjectKind,
	namespace: NamespaceId,
	name: &str,
) -> Result<String, ValueError> {
	let namespace = catalog.get_namespace(&mut Transaction::Admin(txn), namespace)?;
	Ok(format!("{kind} `{}.{name}`", namespace.name()))
}

pub(crate) fn find_relationship_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(&Relationship) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for relationship in catalog.list_relationships_all(&mut Transaction::Admin(txn))? {
		if uses(&relationship) {
			let kind = CatalogObjectKind::Relationship;
			dependents.push(describe(catalog, txn, kind, relationship.namespace, &relationship.name)?);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_connector_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(Connection<'_>) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for source in catalog.list_sources_all(&mut Transaction::Admin(txn))? {
		if uses(Connection {
			owner: source.namespace,
			namespace: source.target_namespace,
			name: &source.target_name,
		}) {
			let kind = CatalogObjectKind::Source;
			dependents.push(describe(catalog, txn, kind, source.namespace, &source.name)?);
		}
	}
	for sink in catalog.list_sinks_all(&mut Transaction::Admin(txn))? {
		if uses(Connection {
			owner: sink.namespace,
			namespace: sink.source_namespace,
			name: &sink.source_name,
		}) {
			dependents.push(describe(catalog, txn, CatalogObjectKind::Sink, sink.namespace, &sink.name)?);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_handler_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(EventUse) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for procedure in catalog.list_procedures_all(&mut Transaction::Admin(txn))? {
		let Some(variant) = procedure.event_variant() else {
			continue;
		};
		if uses(EventUse {
			owner: procedure.namespace(),
			sumtype: variant.sumtype_id,
		}) {
			let kind = CatalogObjectKind::Handler;
			dependents.push(describe(catalog, txn, kind, procedure.namespace(), procedure.name())?);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_binding_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(ProcedureUse) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for binding in catalog.list_bindings_all(&mut Transaction::Admin(txn))? {
		if uses(ProcedureUse {
			owner: binding.namespace,
			procedure: binding.procedure_id,
		}) {
			let kind = CatalogObjectKind::Binding;
			dependents.push(describe(catalog, txn, kind, binding.namespace, &binding.name)?);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_series_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(&Series) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for series in catalog.list_series(&mut Transaction::Admin(txn))? {
		if uses(&series) {
			let kind = CatalogObjectKind::Series;
			dependents.push(describe(catalog, txn, kind, series.namespace, &series.name)?);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_column_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	columns: &[ColumnInfo],
	check: impl Fn(&ColumnInfo) -> Option<String>,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for info in columns {
		if let Some(suffix) = check(info) {
			let ns = catalog.find_namespace(&mut Transaction::Admin(txn), info.namespace)?;
			let ns_name = ns.map(|n| n.name().to_string()).unwrap_or_else(|| "?".to_string());
			let mut desc = format!(
				"column `{}` in {} `{}.{}`",
				info.column.name, info.entity_kind, ns_name, info.entity_name
			);
			if !suffix.is_empty() {
				desc.push_str(&suffix);
			}
			dependents.push(desc);
		}
	}
	Ok(dependents)
}

pub(crate) fn find_flow_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	dags: &[FlowDag],
	flows: &[Flow],
	check: impl Fn(&OperatorDef) -> bool,
) -> Result<Vec<String>, ValueError> {
	txn.mark_range(FlowKey::full_scan())?;
	let mut dependents = Vec::new();
	for dag in dags {
		if dag.get_operator_ids().any(|id| dag.get_operator(&id).is_some_and(|node| check(&node.ty)))
			&& let Some(flow) = flows.iter().find(|f| f.id == dag.id())
		{
			let ns = catalog.find_namespace(&mut Transaction::Admin(txn), flow.namespace)?;
			let ns_name = ns.map(|n| n.name().to_string()).unwrap_or_else(|| "?".to_string());
			dependents.push(format!("flow `{}.{}`", ns_name, flow.name));
		}
	}
	Ok(dependents)
}

pub(crate) fn reads_table(operator: &OperatorDef, id: TableId) -> bool {
	matches!(operator, OperatorDef::SourceTable { table, .. } if *table == id)
		|| matches!(operator, OperatorDef::Lookup { right: LookupObject::Table(table), .. } if *table == id)
}
