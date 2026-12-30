// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::flow::{FlowCatalog, FlowToCreate};
use reifydb_model::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{Flow, FlowEdgeId, FlowId, OperatorId},
		id::object::NamespaceId,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl FlowCatalog for CatalogImpl {
	fn find_flow_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Flow>, ValueError> {
		CatalogImpl::find_flow_by_name(self, txn, namespace, name)
	}

	fn find_flow_dag(&self, txn: &mut Transaction<'_>, id: FlowId) -> Result<Option<FlowDag>, ValueError> {
		CatalogImpl::find_flow_dag(self, txn, id)
	}

	fn get_flow_dag(&self, txn: &mut Transaction<'_>, id: FlowId) -> Result<FlowDag, ValueError> {
		CatalogImpl::get_flow_dag(self, txn, id)
	}

	fn create_flow(
		&self,
		txn: &mut AdminTransaction,
		to_create: FlowToCreate,
		dag: FlowDag,
	) -> Result<Flow, ValueError> {
		CatalogImpl::create_flow(self, txn, to_create, dag)
	}

	fn drop_flow(&self, txn: &mut AdminTransaction, flow: Flow) -> Result<(), ValueError> {
		CatalogImpl::drop_flow(self, txn, flow)
	}

	fn list_flows_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Flow>, ValueError> {
		CatalogImpl::list_flows_all(self, txn)
	}

	fn list_flow_dags_asc(&self, txn: &mut Transaction<'_>) -> Result<Vec<FlowDag>, ValueError> {
		CatalogImpl::list_flow_dags_asc(self, txn)
	}

	fn list_transactional_flow_dags(&self, txn: &mut Transaction<'_>) -> Result<Arc<[FlowDag]>, ValueError> {
		CatalogImpl::list_transactional_flow_dags(self, txn)
	}

	fn poison_flow(&self, txn: &mut AdminTransaction, flow_id: FlowId, reason: String) -> Result<(), ValueError> {
		CatalogImpl::poison_flow(self, txn, flow_id, reason)
	}

	fn next_flow_id(&self, txn: &mut AdminTransaction) -> Result<FlowId, ValueError> {
		CatalogImpl::next_flow_id(self, txn)
	}

	fn next_operator_id(&self, txn: &mut AdminTransaction) -> Result<OperatorId, ValueError> {
		CatalogImpl::next_operator_id(self, txn)
	}

	fn next_flow_edge_id(&self, txn: &mut AdminTransaction) -> Result<FlowEdgeId, ValueError> {
		CatalogImpl::next_flow_edge_id(self, txn)
	}
}
