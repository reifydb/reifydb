// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use reifydb_catalog_api::error::CatalogError;
use reifydb_core::event::EventBus;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{object::NamespaceId, routine::ProcedureId},
		procedure::{ExternWasmModuleId, Procedure, ProcedureParam},
	},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::{
	interceptor::interceptors::Interceptors, multi::transaction::MultiTransaction, single::SingleTransaction,
	transaction::admin::AdminTransaction,
};
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::ensure_namespace;
use crate::{cache::CatalogCache, catalog::CatalogImpl};

#[derive(Debug, Clone)]
pub enum EphemeralProcedureDescriptor {
	InProcess {
		namespace: NamespaceId,
		name: String,
		params: Vec<ProcedureParam>,
		return_type: Option<TypeConstraint>,
		handler_name: String,
	},
	ExternC {
		namespace: NamespaceId,
		name: String,
		params: Vec<ProcedureParam>,
		return_type: Option<TypeConstraint>,
		handler_name: String,
		library_path: PathBuf,
		entry_symbol: String,
	},
	ExternWasm {
		namespace: NamespaceId,
		name: String,
		params: Vec<ProcedureParam>,
		return_type: Option<TypeConstraint>,
		handler_name: String,
		module_id: ExternWasmModuleId,
	},
}

impl EphemeralProcedureDescriptor {
	pub fn namespace(&self) -> NamespaceId {
		match self {
			EphemeralProcedureDescriptor::InProcess {
				namespace,
				..
			}
			| EphemeralProcedureDescriptor::ExternC {
				namespace,
				..
			}
			| EphemeralProcedureDescriptor::ExternWasm {
				namespace,
				..
			} => *namespace,
		}
	}

	pub fn name(&self) -> &str {
		match self {
			EphemeralProcedureDescriptor::InProcess {
				name,
				..
			}
			| EphemeralProcedureDescriptor::ExternC {
				name,
				..
			}
			| EphemeralProcedureDescriptor::ExternWasm {
				name,
				..
			} => name,
		}
	}
}

pub fn load_ephemeral_procedures(
	catalog: &CatalogCache,
	descriptors: Vec<EphemeralProcedureDescriptor>,
	version: CommitVersion,
) -> Result<(), ValueError> {
	let mut seen: HashMap<ProcedureId, String> = HashMap::new();

	let mut to_clear = Vec::new();
	for entry in catalog.procedures.iter() {
		if let Some(p) = entry.value().get_latest()
			&& !p.is_persistent()
		{
			to_clear.push(p.id());
		}
	}
	for id in to_clear {
		catalog.set_procedure(id, version, None);
	}

	for desc in descriptors {
		let id = ProcedureId::ephemeral_of(desc.namespace(), desc.name());
		let qualified = format!("{}::{}", desc.namespace(), desc.name());
		if let Some(first) = seen.insert(id, qualified.clone()) {
			return Err(CatalogError::EphemeralProcedureIdCollision {
				first,
				second: qualified,
				id: id.into(),
			}
			.into());
		}

		let proc = match desc {
			EphemeralProcedureDescriptor::InProcess {
				namespace,
				name,
				params,
				return_type,
				handler_name,
			} => Procedure::InProcess {
				id,
				namespace,
				name,
				params,
				return_type,
				handler_name,
			},
			EphemeralProcedureDescriptor::ExternC {
				namespace,
				name,
				params,
				return_type,
				handler_name,
				library_path,
				entry_symbol,
			} => Procedure::ExternC {
				id,
				namespace,
				name,
				params,
				return_type,
				handler_name,
				library_path,
				entry_symbol,
			},
			EphemeralProcedureDescriptor::ExternWasm {
				namespace,
				name,
				params,
				return_type,
				handler_name,
				module_id,
			} => Procedure::ExternWasm {
				id,
				namespace,
				name,
				params,
				return_type,
				handler_name,
				module_id,
			},
		};
		catalog.set_procedure(id, version, Some(proc));
	}

	Ok(())
}

pub fn bootstrap_system_procedures(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	catalog: &CatalogCache,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());

	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);

	ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::SYSTEM_PROCEDURE,
		"system::procedure",
		"procedure",
		NamespaceId::SYSTEM,
	)?;

	let rql_namespace =
		ensure_namespace(&catalog_api, &mut admin, NamespaceId::RQL, "rql", "rql", NamespaceId::ROOT)?;

	let rql_query_param = || ProcedureParam {
		name: "query".to_string(),
		param_type: TypeConstraint::of(ValueType::Utf8),
	};

	let graphql_import_params = || {
		["graphql", "namespace"]
			.map(|name| ProcedureParam {
				name: name.to_string(),
				param_type: TypeConstraint::of(ValueType::Utf8),
			})
			.to_vec()
	};

	let graphql_namespace = ensure_namespace(
		&catalog_api,
		&mut admin,
		NamespaceId::GRAPHQL,
		"graphql",
		"graphql",
		NamespaceId::ROOT,
	)?;

	let descriptors = vec![
		EphemeralProcedureDescriptor::InProcess {
			namespace: ensure_namespace(
				&catalog_api,
				&mut admin,
				NamespaceId::SYSTEM_CONFIG,
				"system::config",
				"config",
				NamespaceId::SYSTEM,
			)?,
			name: "set".to_string(),
			params: vec![
				ProcedureParam {
					name: "key".to_string(),
					param_type: TypeConstraint::of(ValueType::Utf8),
				},
				ProcedureParam {
					name: "value".to_string(),
					param_type: TypeConstraint::of(ValueType::Any),
				},
			],
			return_type: None,
			handler_name: "system::config::set".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: ensure_namespace(
				&catalog_api,
				&mut admin,
				NamespaceId::STORAGE,
				"storage",
				"storage",
				NamespaceId::ROOT,
			)?,
			name: "advance".to_string(),
			params: vec![
				ProcedureParam {
					name: "objects".to_string(),
					param_type: TypeConstraint::of(ValueType::Any),
				},
				ProcedureParam {
					name: "complete_through".to_string(),
					param_type: TypeConstraint::of(ValueType::DateTime),
				},
			],
			return_type: None,
			handler_name: "storage::advance".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: rql_namespace,
			name: "tokenize".to_string(),
			params: vec![rql_query_param()],
			return_type: None,
			handler_name: "rql::tokenize".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: rql_namespace,
			name: "ast".to_string(),
			params: vec![rql_query_param()],
			return_type: None,
			handler_name: "rql::ast".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: rql_namespace,
			name: "logical".to_string(),
			params: vec![rql_query_param()],
			return_type: None,
			handler_name: "rql::logical".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: rql_namespace,
			name: "explain".to_string(),
			params: vec![rql_query_param()],
			return_type: None,
			handler_name: "rql::explain".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: graphql_namespace,
			name: "explain".to_string(),
			params: vec![
				ProcedureParam {
					name: "query".to_string(),
					param_type: TypeConstraint::of(ValueType::Utf8),
				},
				ProcedureParam {
					name: "namespace".to_string(),
					param_type: TypeConstraint::optional_of(ValueType::Utf8),
				},
			],
			return_type: None,
			handler_name: "graphql::explain".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: graphql_namespace,
			name: "explain_import".to_string(),
			params: graphql_import_params(),
			return_type: None,
			handler_name: "graphql::explain_import".to_string(),
		},
		EphemeralProcedureDescriptor::InProcess {
			namespace: graphql_namespace,
			name: "import".to_string(),
			params: graphql_import_params(),
			return_type: None,
			handler_name: "graphql::import".to_string(),
		},
	];

	let commit_version = admin.commit()?;

	load_ephemeral_procedures(catalog, descriptors, commit_version)?;

	Ok(())
}

#[cfg(test)]
mod tests;
