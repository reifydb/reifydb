// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	error::diagnostic::catalog::{dictionary_not_found, namespace_not_found},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		policy::{DataOp, PolicyTargetType},
	},
	value::{cast::cast_value, write::check_digest_write_type},
};
use reifydb_evaluate::{
	stack::{SymbolTable, Variable},
	tree::row::overlay_row,
};
use reifydb_rql::nodes::mutate::InsertDictionaryNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{
		Value,
		dictionary::DictionaryEntryId,
		identity::IdentityId,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use super::{
	input::drain_rows,
	returning::{ImageRows, evaluate_returning},
};
use crate::{
	policy::PolicyEvaluator,
	transaction::operation::dictionary::DictionaryOperations,
	vm::{
		instruction::result::result_rows,
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, query_budget},
		},
	},
};

pub(crate) fn insert_dictionary(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertDictionaryNode,
	symbols: &mut SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let namespace_name = plan.target.namespace().name();

	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};

	let dictionary_name = plan.target.name();
	let Some(dictionary) = services.catalog.find_dictionary_by_name(txn, namespace.id(), dictionary_name)? else {
		let fragment = plan.target.identifier().clone();
		return_error!(dictionary_not_found(fragment.clone(), namespace_name, dictionary_name,));
	};

	let execution_context = Arc::new(QueryContext {
		services: services.clone(),
		source: None,
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: Params::None,
		symbols: symbols.clone(),
		identity: caller,
		memory: query_budget(services),
		statement: txn.context().statement,
	});

	let mut input_node = compile(*plan.input, txn, execution_context.clone())?;
	let input = drain_rows(&mut input_node, txn, &execution_context)?;
	let layout = input_node.layout();
	let mut values: Vec<Value> = Vec::new();
	if !input.is_empty() {
		let evaluator = PolicyEvaluator::new(services, symbols);
		if let Some(compiled) = evaluator.compile_write_policies(
			txn,
			namespace_name,
			dictionary_name,
			DataOp::Insert,
			PolicyTargetType::Dictionary,
		)? {
			let policies = evaluator.bind_rows(&compiled, layout, txn.identity(), false);
			for row in &input {
				policies.enforce(row)?;
			}
		}
		let source = match layout.position("value") {
			Some(index) => Some(layout.columns()[index].slot),
			None => layout.user_columns().next().map(|column| column.slot),
		};
		if let Some(slot) = source {
			for row in &input {
				let value = row.value(slot);
				if !matches!(value, Value::None { .. }) {
					values.push(coerce_value_to_dictionary_type(value, &dictionary.value_type)?);
				}
			}
		}
	}

	let ids = txn.intern_values(&dictionary, values.clone())?;

	if let Some(returning_exprs) = &plan.returning {
		let images = ImageRows {
			layout: RowLayout::overlay([
				("id".to_string(), FieldType::from(dictionary.id_type.clone())),
				("value".to_string(), FieldType::from(dictionary.value_type.clone())),
			])?,
			rows: ids
				.iter()
				.zip(&values)
				.map(|(id, value)| {
					Ok(overlay_row([
						cast_value(Value::Uint128(id.to_u128()), &dictionary.id_type)?,
						value.clone(),
					]))
				})
				.collect::<Result<_, ValueError>>()?,
		};
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}

	if ids.is_empty() {
		return result_rows(
			&["namespace", "dictionary", "inserted"],
			vec![vec![
				Value::Utf8(namespace.name().to_string()),
				Value::Utf8(dictionary.name.clone()),
				Value::Uint64(0),
			]],
		);
	}

	let id_type = match dictionary.id_type {
		ValueType::Uint8 | ValueType::Uint16 | ValueType::Uint32 | ValueType::Uint128 => {
			dictionary.id_type.clone()
		}
		_ => ValueType::Uint64,
	};
	let layout = RowLayout::overlay([
		("namespace".to_string(), FieldType::from(ValueType::Utf8)),
		("dictionary".to_string(), FieldType::from(ValueType::Utf8)),
		("id".to_string(), FieldType::from(id_type.clone())),
		("value".to_string(), FieldType::from(dictionary.value_type.clone())),
	])?;
	let rows = ids
		.iter()
		.zip(values)
		.map(|(id, value)| {
			overlay_row([
				Value::Utf8(namespace.name().to_string()),
				Value::Utf8(dictionary.name.clone()),
				id_value(id, &id_type),
				value,
			])
		})
		.collect();
	Ok(Variable::rows(Arc::new(layout), Arc::new(rows)))
}

fn coerce_value_to_dictionary_type(value: Value, target_type: &ValueType) -> Result<Value, ValueError> {
	let display = value.to_string();
	check_digest_write_type(&value.get_type(), &TypeSpec::bare(target_type.clone()), || {
		Fragment::internal(&display)
	})?;
	cast_value(value, target_type)
}

fn id_value(id: &DictionaryEntryId, id_type: &ValueType) -> Value {
	match (id_type, id) {
		(ValueType::Uint8, DictionaryEntryId::U8(n)) => Value::Uint8(*n),
		(ValueType::Uint8, _) => Value::Uint8(0),
		(ValueType::Uint16, DictionaryEntryId::U16(n)) => Value::Uint16(*n),
		(ValueType::Uint16, _) => Value::Uint16(0),
		(ValueType::Uint32, DictionaryEntryId::U32(n)) => Value::Uint32(*n),
		(ValueType::Uint32, _) => Value::Uint32(0),
		(ValueType::Uint128, DictionaryEntryId::U128(n)) => Value::Uint128(*n),
		(ValueType::Uint128, _) => Value::Uint128(0),
		(_, DictionaryEntryId::U64(n)) => Value::Uint64(*n),
		(_, _) => Value::Uint64(0),
	}
}
