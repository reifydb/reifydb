// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::ProcedureId},
	procedure::{Procedure, ProcedureParam, RqlTrigger, RunAs},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, sumtype::VariantRef},
};

#[derive(Debug, Clone)]
pub enum ResolvedProcedure {
	Local(Procedure),
	Remote {
		address: String,
		token: Option<String>,
	},

	Test(Procedure),
}

#[derive(Debug, Clone)]
pub enum ProcedureToCreate {
	Rql {
		name: Fragment,
		namespace: NamespaceId,
		params: Vec<ProcedureParam>,
		return_type: Option<TypeConstraint>,
		body: String,
		trigger: RqlTrigger,
		run_as: RunAs,
	},
	Test {
		name: Fragment,
		namespace: NamespaceId,
		params: Vec<ProcedureParam>,
		return_type: Option<TypeConstraint>,
		body: String,
		run_as: RunAs,
	},
}

impl ProcedureToCreate {
	pub fn name(&self) -> &Fragment {
		match self {
			ProcedureToCreate::Rql {
				name,
				..
			}
			| ProcedureToCreate::Test {
				name,
				..
			} => name,
		}
	}

	pub fn namespace(&self) -> NamespaceId {
		match self {
			ProcedureToCreate::Rql {
				namespace,
				..
			}
			| ProcedureToCreate::Test {
				namespace,
				..
			} => *namespace,
		}
	}
}

pub trait ProcedureCatalog {
	fn find_procedure_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Procedure>, ValueError>;

	fn find_procedure_by_qualified_name(
		&self,
		txn: &mut Transaction<'_>,
		qualified_name: &str,
	) -> Result<Option<ResolvedProcedure>, ValueError>;

	fn list_procedures_for_variant(
		&self,
		txn: &mut Transaction<'_>,
		variant: VariantRef,
	) -> Result<Vec<Procedure>, ValueError>;

	fn create_procedure(
		&self,
		txn: &mut AdminTransaction,
		to_create: ProcedureToCreate,
	) -> Result<Procedure, ValueError>;

	fn list_procedures_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Procedure>, ValueError>;

	fn drop_procedure(&self, txn: &mut AdminTransaction, id: ProcedureId) -> Result<(), ValueError>;
}
