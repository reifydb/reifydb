// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{Flow, FlowEdgeId, FlowId, OperatorId},
		id::object::NamespaceId,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::name::{NameAllowed, QualifiedName};

#[derive(Debug, Clone)]
pub struct FlowToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub allowed: NameAllowed,
}

impl FlowToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait FlowCatalog {
	fn find_flow_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Flow>, ValueError>;

	fn find_flow_dag(&self, txn: &mut Transaction<'_>, id: FlowId) -> Result<Option<FlowDag>, ValueError>;

	fn get_flow_dag(&self, txn: &mut Transaction<'_>, id: FlowId) -> Result<FlowDag, ValueError>;

	fn create_flow(
		&self,
		txn: &mut AdminTransaction,
		to_create: FlowToCreate,
		dag: FlowDag,
	) -> Result<Flow, ValueError>;

	fn drop_flow(&self, txn: &mut AdminTransaction, flow: Flow) -> Result<(), ValueError>;

	fn list_flows_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Flow>, ValueError>;

	fn list_flow_dags_asc(&self, txn: &mut Transaction<'_>) -> Result<Vec<FlowDag>, ValueError>;

	fn list_transactional_flow_dags(&self, txn: &mut Transaction<'_>) -> Result<Arc<[FlowDag]>, ValueError>;

	fn poison_flow(&self, txn: &mut AdminTransaction, flow_id: FlowId, reason: String) -> Result<(), ValueError>;

	fn next_flow_id(&self, txn: &mut AdminTransaction) -> Result<FlowId, ValueError>;

	fn next_operator_id(&self, txn: &mut AdminTransaction) -> Result<OperatorId, ValueError>;

	fn next_flow_edge_id(&self, txn: &mut AdminTransaction) -> Result<FlowEdgeId, ValueError>;
}
