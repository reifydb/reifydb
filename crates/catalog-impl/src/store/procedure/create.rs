// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::procedure::ProcedureToCreate,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_model::{
	interface::catalog::{
		id::{object::NamespaceId, routine::ProcedureId},
		procedure::{Procedure, ProcedureParam, RqlTrigger, RunAs},
	},
	key::{
		namespace::NamespaceProcedureKey,
		procedure::{ProcedureKey, ProcedureParamKey},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};
use serde_json::to_string;

use crate::{
	CatalogStore,
	store::{
		procedure::shape::{
			RUN_AS_CALLER, RUN_AS_SYSTEM, TRIGGER_CALL, TRIGGER_EVENT, VARIANT_RQL, VARIANT_TEST,
			namespace_procedure, procedure, procedure_param,
		},
		sequence::system::SystemSequence,
	},
};

impl CatalogStore {
	pub(crate) fn create_procedure(
		txn: &mut AdminTransaction,
		to_create: ProcedureToCreate,
	) -> Result<Procedure, ValueError> {
		let namespace_id = to_create.namespace();
		let name = to_create.name().clone();
		let name_text = name.text().to_string();

		if let Some(existing) =
			Self::find_procedure_by_name(&mut Transaction::Admin(&mut *txn), namespace_id, &name_text)?
		{
			let namespace = Self::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
			let kind = if matches!(existing, Procedure::Test { .. }) {
				CatalogObjectKind::TestProcedure
			} else {
				CatalogObjectKind::Procedure
			};
			return Err(CatalogError::AlreadyExists {
				kind,
				namespace: namespace.name().to_string(),
				name: name_text,
				fragment: name,
			}
			.into());
		}

		let id = SystemSequence::next_procedure_id(txn)?;
		Self::create_procedure_with_id(txn, id, to_create)
	}

	pub(crate) fn create_procedure_with_id(
		txn: &mut AdminTransaction,
		id: ProcedureId,
		to_create: ProcedureToCreate,
	) -> Result<Procedure, ValueError> {
		match to_create {
			ProcedureToCreate::Rql {
				name,
				namespace,
				params,
				return_type,
				body,
				trigger,
				run_as,
			} => {
				let name_text = name.text().to_string();
				store_procedure_row(
					txn,
					id,
					namespace,
					&name_text,
					VARIANT_RQL,
					&body,
					&trigger,
					&return_type,
					run_as,
				)?;
				link_procedure_to_namespace(txn, namespace, id, &name_text)?;
				insert_params(txn, id, &name, &params)?;
				Ok(Procedure::Rql {
					id,
					namespace,
					name: name_text,
					params,
					return_type,
					body,
					trigger,
					run_as,
				})
			}
			ProcedureToCreate::Test {
				name,
				namespace,
				params,
				return_type,
				body,
				run_as,
			} => {
				let name_text = name.text().to_string();
				store_procedure_row(
					txn,
					id,
					namespace,
					&name_text,
					VARIANT_TEST,
					&body,
					&RqlTrigger::Call,
					&return_type,
					run_as,
				)?;
				link_procedure_to_namespace(txn, namespace, id, &name_text)?;
				insert_params(txn, id, &name, &params)?;
				Ok(Procedure::Test {
					id,
					namespace,
					name: name_text,
					params,
					return_type,
					body,
					run_as,
				})
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
fn store_procedure_row(
	txn: &mut AdminTransaction,
	id: ProcedureId,
	namespace: NamespaceId,
	name: &str,
	variant: u8,
	body: &str,
	trigger: &RqlTrigger,
	return_type: &Option<TypeConstraint>,
	run_as: RunAs,
) -> Result<(), ValueError> {
	let mut row = procedure::allocate();
	procedure::set_id(&mut row, u64::from(id));
	procedure::set_namespace(&mut row, u64::from(namespace));
	procedure::set_name(&mut row, name);
	procedure::set_variant(&mut row, variant);
	procedure::set_body(&mut row, body);

	let (trigger_kind, sumtype, vidx) = match trigger {
		RqlTrigger::Call => (TRIGGER_CALL, 0u64, 0u16),
		RqlTrigger::Event {
			variant: v,
		} => (TRIGGER_EVENT, v.sumtype_id.0, v.variant_tag as u16),
	};
	procedure::set_trigger_kind(&mut row, trigger_kind);
	procedure::set_trigger_variant_sumtype(&mut row, sumtype);
	procedure::set_trigger_variant_index(&mut row, vidx);

	let return_type_json = match return_type {
		Some(rt) => to_string(rt).expect("TypeConstraint serializes"),
		None => String::new(),
	};
	procedure::set_return_type(&mut row, &return_type_json);
	procedure::set_run_as(
		&mut row,
		match run_as {
			RunAs::Caller => RUN_AS_CALLER,
			RunAs::System => RUN_AS_SYSTEM,
		},
	);

	txn.set(vec![(ProcedureKey::new(id).into(), row.freeze().into())])?;
	Ok(())
}

fn link_procedure_to_namespace(
	txn: &mut AdminTransaction,
	namespace: NamespaceId,
	procedure: ProcedureId,
	name: &str,
) -> Result<(), ValueError> {
	let mut row = namespace_procedure::allocate();
	namespace_procedure::set_id(&mut row, u64::from(procedure));
	namespace_procedure::set_name(&mut row, name);
	txn.set(vec![(NamespaceProcedureKey::new(namespace, procedure).into(), row.freeze().into())])?;
	Ok(())
}

fn insert_params(
	txn: &mut AdminTransaction,
	procedure: ProcedureId,
	name: &Fragment,
	params: &[ProcedureParam],
) -> Result<(), ValueError> {
	for (position, param) in params.iter().enumerate() {
		let Ok(index) = u16::try_from(position) else {
			return Err(CatalogError::InvalidDefinition {
				kind: CatalogObjectKind::Procedure,
				name: name.text().to_string(),
				field: "parameters",
				reason: "must be at most 65536".to_string(),
				fragment: name.clone(),
			}
			.into());
		};
		let mut row = procedure_param::allocate();
		procedure_param::set_procedure_id(&mut row, u64::from(procedure));
		procedure_param::set_index(&mut row, index);
		procedure_param::set_name(&mut row, &param.name);
		let json = to_string(&param.param_type).expect("TypeConstraint serializes");
		procedure_param::set_type_constraint(&mut row, &json);
		txn.set(vec![(ProcedureParamKey::new(procedure, index).into(), row.freeze().into())])?;
	}
	Ok(())
}
