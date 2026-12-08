// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	error::diagnostic::catalog::{dictionary_not_found, namespace_not_found},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		policy::{DataOp, PolicyTargetType},
	},
	value::{
		batch::batch,
		column::{builder::ColumnBuilder, cast::cast_value, factory, write::check_digest_write_type},
	},
};
use reifydb_evaluate::stack::SymbolTable;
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
		value_type::{ValueType, field::FieldType},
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
		services::Services,
		volcano::{
			compile::compile,
			layout::{RowLayout, overlay_row},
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
) -> Result<RecordBatch, ValueError> {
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
		return batch(vec![
			factory::utf8("namespace", vec![namespace.name()]),
			factory::utf8("dictionary", vec![dictionary.name.clone()]),
			factory::uint64("inserted", vec![0]),
		]);
	}

	let id_column = build_id_column(&ids, dictionary.id_type)?;

	let value_column = build_value_column(&values, dictionary.value_type);

	batch(vec![
		factory::utf8("namespace", vec![namespace.name(); ids.len()]),
		factory::utf8("dictionary", vec![dictionary.name.clone(); ids.len()]),
		id_column,
		value_column,
	])
}

fn coerce_value_to_dictionary_type(value: Value, target_type: &ValueType) -> Result<Value, ValueError> {
	let display = value.to_string();
	check_digest_write_type(&value.get_type(), target_type, || Fragment::internal(&display))?;
	cast_value(value, target_type)
}

fn build_id_column(ids: &[DictionaryEntryId], id_type: ValueType) -> Result<(FieldRef, ArrayRef), ValueError> {
	let data = match id_type {
		ValueType::Uint8 => {
			let vals: Vec<u8> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U1(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint8("id", vals)
		}
		ValueType::Uint16 => {
			let vals: Vec<u16> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U2(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint16("id", vals)
		}
		ValueType::Uint32 => {
			let vals: Vec<u32> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U4(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint32("id", vals)
		}
		ValueType::Uint64 => {
			let vals: Vec<u64> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U8(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint64("id", vals)
		}
		ValueType::Uint128 => {
			let vals: Vec<u128> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U16(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint128("id", vals)
		}
		_ => {
			let vals: Vec<u64> = ids
				.iter()
				.map(|id| match id {
					DictionaryEntryId::U8(n) => *n,
					_ => 0,
				})
				.collect();
			factory::uint64("id", vals)
		}
	};

	Ok(data)
}

fn build_value_column(values: &[Value], value_type: ValueType) -> (FieldRef, ArrayRef) {
	let mut data = ColumnBuilder::with_capacity(value_type, values.len());
	for value in values {
		data.push_value(value.clone());
	}
	data.finish("value")
}
