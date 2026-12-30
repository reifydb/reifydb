// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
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
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		sumtype::{SumTypeId, VariantRef},
	},
};
use serde_json::from_str;

use crate::{
	CatalogStore,
	store::procedure::shape::{
		RUN_AS_CALLER, RUN_AS_SYSTEM, TRIGGER_EVENT, VARIANT_TEST, namespace_procedure, procedure,
		procedure_param,
	},
};

impl CatalogStore {
	pub(crate) fn find_procedure(
		rx: &mut Transaction<'_>,
		id: ProcedureId,
	) -> Result<Option<Procedure>, ValueError> {
		let Some(multi) = rx.get(&[ProcedureKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};
		let params = load_params(rx, id)?;
		Ok(Some(decode_procedure(EncodedCatalogRow::view(&multi.bytes), params)))
	}

	pub(crate) fn find_procedure_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Procedure>, ValueError> {
		let mut found_id = None;
		let mut stream = rx.range(NamespaceProcedureKey::full_scan(namespace), RangeScope::All, 1024)?;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let candidate = namespace_procedure::get_name(bytes);
			if candidate == name {
				found_id = Some(ProcedureId::from_raw(namespace_procedure::get_id(bytes)));
				break;
			}
		}
		drop(stream);

		let Some(id) = found_id else {
			return Ok(None);
		};
		Self::find_procedure(rx, id)
	}
}

pub(crate) fn load_params(
	rx: &mut Transaction<'_>,
	procedure_id: ProcedureId,
) -> Result<Vec<ProcedureParam>, ValueError> {
	let mut entries: Vec<(u16, ProcedureParam)> = Vec::new();
	let mut stream = rx.range(ProcedureParamKey::full_scan(procedure_id), RangeScope::All, 1024)?;
	for entry in stream.by_ref() {
		let multi = entry?;
		let bytes = EncodedCatalogRow::view(&multi.bytes);
		let index = procedure_param::get_index(bytes);
		let name = procedure_param::get_name(bytes).to_string();
		let json = procedure_param::get_type_constraint(bytes);
		let param_type: TypeConstraint = from_str(json).expect("TypeConstraint deserializes from stored JSON");
		entries.push((
			index,
			ProcedureParam {
				name,
				param_type,
			},
		));
	}
	drop(stream);
	entries.sort_by_key(|(i, _)| *i);
	Ok(entries.into_iter().map(|(_, p)| p).collect())
}

pub(crate) fn decode_procedure(bytes: &EncodedCatalogRow, params: Vec<ProcedureParam>) -> Procedure {
	let id = ProcedureId::from_raw(procedure::get_id(bytes));
	let namespace = NamespaceId(procedure::get_namespace(bytes));
	let name = procedure::get_name(bytes).to_string();
	let variant = procedure::get_variant(bytes);
	let body = procedure::get_body(bytes).to_string();

	let return_type_json = procedure::get_return_type(bytes);
	let return_type: Option<TypeConstraint> = if return_type_json.is_empty() {
		None
	} else {
		Some(from_str(return_type_json).expect("TypeConstraint deserializes from stored JSON"))
	};

	let run_as = match procedure::try_get_run_as(bytes) {
		Some(RUN_AS_CALLER) => RunAs::Caller,
		Some(RUN_AS_SYSTEM) => RunAs::System,
		Some(other) => panic!("procedure {id:?} has unknown stored run_as byte {other}"),
		None => panic!("procedure {id:?} predates run_as; recreate it"),
	};

	if variant == VARIANT_TEST {
		Procedure::Test {
			id,
			namespace,
			name,
			params,
			return_type,
			body,
			run_as,
		}
	} else {
		let trigger_kind = procedure::get_trigger_kind(bytes);
		let trigger = if trigger_kind == TRIGGER_EVENT {
			let sumtype = procedure::get_trigger_variant_sumtype(bytes);
			let vidx = procedure::get_trigger_variant_index(bytes);
			RqlTrigger::Event {
				variant: VariantRef {
					sumtype_id: SumTypeId(sumtype),
					variant_tag: vidx as u8,
				},
			}
		} else {
			RqlTrigger::Call
		};
		Procedure::Rql {
			id,
			namespace,
			name,
			params,
			return_type,
			body,
			trigger,
			run_as,
		}
	}
}
