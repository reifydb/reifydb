// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
	store::column::list::ColumnInfo,
};
use reifydb_model::{
	flow::{
		dag::FlowDag,
		operator::{LookupObject, OperatorDef},
	},
	interface::catalog::{
		durable_subscription::DurableSubscription,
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

struct Dependent<'a> {
	kind: CatalogObjectKind,
	namespace: NamespaceId,
	name: &'a str,
}

impl Dependent<'_> {
	fn describe(&self, catalog: &Catalog, transaction: &mut AdminTransaction) -> Result<String, ValueError> {
		let namespace = catalog.get_namespace(&mut Transaction::Admin(transaction), self.namespace)?;
		Ok(format!("{} `{}.{}`", self.kind, namespace.name(), self.name))
	}
}

pub(crate) fn find_relationship_dependents(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	uses: impl Fn(&Relationship) -> bool,
) -> Result<Vec<String>, ValueError> {
	let mut dependents = Vec::new();
	for relationship in catalog.list_relationships_all(&mut Transaction::Admin(txn))? {
		if uses(&relationship) {
			dependents.push(Dependent {
				kind: CatalogObjectKind::Relationship,
				namespace: relationship.namespace,
				name: &relationship.name,
			}
			.describe(catalog, txn)?);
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
			dependents.push(Dependent {
				kind: CatalogObjectKind::Source,
				namespace: source.namespace,
				name: &source.name,
			}
			.describe(catalog, txn)?);
		}
	}
	for sink in catalog.list_sinks_all(&mut Transaction::Admin(txn))? {
		if uses(Connection {
			owner: sink.namespace,
			namespace: sink.source_namespace,
			name: &sink.source_name,
		}) {
			dependents.push(Dependent {
				kind: CatalogObjectKind::Sink,
				namespace: sink.namespace,
				name: &sink.name,
			}
			.describe(catalog, txn)?);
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
			dependents.push(Dependent {
				kind: CatalogObjectKind::Handler,
				namespace: procedure.namespace(),
				name: procedure.name(),
			}
			.describe(catalog, txn)?);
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
			dependents.push(Dependent {
				kind: CatalogObjectKind::Binding,
				namespace: binding.namespace,
				name: &binding.name,
			}
			.describe(catalog, txn)?);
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
			dependents.push(Dependent {
				kind: CatalogObjectKind::Series,
				namespace: series.namespace,
				name: &series.name,
			}
			.describe(catalog, txn)?);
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
			if let Some(subscription) = find_durable_subscription_of(catalog, txn, flow)? {
				dependents.push(Dependent {
					kind: CatalogObjectKind::DurableSubscription,
					namespace: subscription.namespace,
					name: &subscription.name,
				}
				.describe(catalog, txn)?);
				continue;
			}
			let ns = catalog.find_namespace(&mut Transaction::Admin(txn), flow.namespace)?;
			let ns_name = ns.map(|n| n.name().to_string()).unwrap_or_else(|| "?".to_string());
			dependents.push(format!("flow `{}.{}`", ns_name, flow.name));
		}
	}
	Ok(dependents)
}

fn find_durable_subscription_of(
	catalog: &Catalog,
	txn: &mut AdminTransaction,
	flow: &Flow,
) -> Result<Option<DurableSubscription>, ValueError> {
	if flow.namespace != NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE {
		return Ok(None);
	}
	let Some(view) = catalog.find_view_by_name(&mut Transaction::Admin(txn), flow.namespace, &flow.name)? else {
		return Ok(None);
	};
	catalog.find_durable_subscription_by_view(&mut Transaction::Admin(txn), view.id())
}

pub(crate) fn reads_table(operator: &OperatorDef, id: TableId) -> bool {
	matches!(operator, OperatorDef::SourceTable { table, .. } if *table == id)
		|| matches!(operator, OperatorDef::Lookup { right: LookupObject::Table(table), .. } if *table == id)
}
