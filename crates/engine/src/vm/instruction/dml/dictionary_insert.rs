// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_core::{
	error::diagnostic::catalog::{dictionary_not_found, namespace_not_found},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			dictionary::Dictionary,
			namespace::Namespace,
			policy::{DataOp, PolicyTargetType},
		},
		resolved::buffer::ResolvedDictionary,
	},
	value::{cast::cast_value, write::check_digest_write_type},
};
use reifydb_evaluate::{
	stack::{SymbolTable, Variable},
	tree::row::overlay_row,
};
use reifydb_rql::nodes::mutate::InsertDictionaryNode;
use reifydb_runtime::context::statement::StatementContext;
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
	input::DmlInput,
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
	let (input, write) = prepare_insert_dictionary(services, txn, plan, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct DictionaryInsertWrite {
	target: ResolvedDictionary,
	namespace: Namespace,
	dictionary: Dictionary,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_insert_dictionary(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertDictionaryNode,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, DictionaryInsertWrite), ValueError> {
	let (namespace, dictionary) = resolve_insert_dictionary_target(services, txn, &plan.target)?;

	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let execution_context = build_insert_dictionary_query_context(services, symbols, caller, statement);

	let input_context = execution_context.clone();
	let input_node = compile(*plan.input, txn, input_context)?;
	let input = DmlInput::new(input_node, (*execution_context).clone());
	let write = DictionaryInsertWrite {
		target: plan.target,
		namespace,
		dictionary,
		returning: plan.returning,
		caller,
	};
	Ok((input, write))
}

impl DictionaryInsertWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let input = DictionaryInput {
			services,
			symbols,
			target: &self.target,
			layout,
			rows,
		};
		let values = input.read_values(txn, &self.dictionary.value_type)?;

		let interned = values.clone();
		let ids = txn.intern_values(&self.dictionary, interned)?;

		let Some(returning_exprs) = &self.returning else {
			return insert_dictionary_result(&self.namespace, &self.dictionary, &ids, values);
		};
		let images = build_dictionary_images(&self.dictionary, &ids, &values)?;
		let transaction_context = txn.context();
		let statement = transaction_context.statement;
		evaluate_returning(services, symbols, returning_exprs, images, self.caller, &statement)
	}
}

fn resolve_insert_dictionary_target(
	services: &Arc<Services>,
	transaction: &mut Transaction<'_>,
	target: &ResolvedDictionary,
) -> Result<(Namespace, Dictionary), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(transaction, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let dictionary_name = target.name();
	let Some(dictionary) =
		services.catalog.find_dictionary_by_name(transaction, namespace.id(), dictionary_name)?
	else {
		let fragment = target.identifier().clone();
		return_error!(dictionary_not_found(fragment.clone(), namespace_name, dictionary_name,));
	};
	Ok((namespace, dictionary))
}

fn build_insert_dictionary_query_context(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> Arc<QueryContext> {
	Arc::new(QueryContext {
		services: services.clone(),
		source: None,
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: Params::None,
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	})
}

struct DictionaryInput<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
	target: &'a ResolvedDictionary,
	layout: &'a RowLayout,
	rows: &'a [Row],
}

impl DictionaryInput<'_> {
	fn read_values(
		&self,
		transaction: &mut Transaction<'_>,
		value_type: &ValueType,
	) -> Result<Vec<Value>, ValueError> {
		let values = Vec::new();
		if self.rows.is_empty() {
			return Ok(values);
		}
		self.enforce_policies(transaction)?;
		let Some(slot) = self.find_value_slot() else {
			return Ok(values);
		};
		self.coerce_values(slot, value_type)
	}

	fn enforce_policies(&self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let Some(compiled) = evaluator.compile_write_policies(
			transaction,
			self.target.namespace().name(),
			self.target.name(),
			DataOp::Insert,
			PolicyTargetType::Dictionary,
		)?
		else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(&compiled, self.layout, transaction.identity(), false);
		for row in self.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn find_value_slot(&self) -> Option<RowSlot> {
		match self.layout.position("value") {
			Some(index) => Some(self.layout.columns()[index].slot),
			None => self.layout.user_columns().next().map(|column| column.slot),
		}
	}

	fn coerce_values(&self, slot: RowSlot, value_type: &ValueType) -> Result<Vec<Value>, ValueError> {
		let mut values = Vec::new();
		for row in self.rows {
			let value = row.value(slot);
			if matches!(value, Value::None { .. }) {
				continue;
			}
			let display = value.to_string();
			check_digest_write_type(&value.get_type(), &TypeSpec::bare(value_type.clone()), || {
				Fragment::internal(&display)
			})?;
			values.push(cast_value(value, value_type)?);
		}
		Ok(values)
	}
}

fn build_dictionary_images(
	dictionary: &Dictionary,
	ids: &[DictionaryEntryId],
	values: &[Value],
) -> Result<ImageRows, ValueError> {
	Ok(ImageRows {
		layout: RowLayout::overlay([
			("id".to_string(), FieldType::from(dictionary.id_type.clone())),
			("value".to_string(), FieldType::from(dictionary.value_type.clone())),
		])?,
		rows: ids
			.iter()
			.zip(values)
			.map(|(id, value)| {
				Ok(overlay_row([
					cast_value(Value::Uint128(id.to_u128()), &dictionary.id_type)?,
					value.clone(),
				]))
			})
			.collect::<Result<_, ValueError>>()?,
	})
}

fn insert_dictionary_result(
	namespace: &Namespace,
	dictionary: &Dictionary,
	ids: &[DictionaryEntryId],
	values: Vec<Value>,
) -> Result<Variable, ValueError> {
	if ids.is_empty() {
		return build_empty_result(namespace, dictionary);
	}
	let id_type = result_id_type(dictionary);
	let id_values = build_id_values(ids, &id_type);
	let layout = build_result_layout(dictionary, id_type)?;
	let rows = build_result_rows(namespace, dictionary, id_values, values);
	let layout = Arc::new(layout);
	let rows = Arc::new(rows);
	let inserted = Variable::rows(layout, rows);
	Ok(inserted)
}

fn build_empty_result(namespace: &Namespace, dictionary: &Dictionary) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "dictionary", "inserted"],
		vec![vec![
			Value::Utf8(namespace.name().to_string()),
			Value::Utf8(dictionary.name.clone()),
			Value::Uint64(0),
		]],
	)
}

fn result_id_type(dictionary: &Dictionary) -> ValueType {
	match dictionary.id_type {
		ValueType::Uint8 | ValueType::Uint16 | ValueType::Uint32 | ValueType::Uint128 => {
			dictionary.id_type.clone()
		}
		_ => ValueType::Uint64,
	}
}

fn build_result_layout(dictionary: &Dictionary, id_type: ValueType) -> Result<RowLayout, ValueError> {
	RowLayout::overlay([
		("namespace".to_string(), FieldType::from(ValueType::Utf8)),
		("dictionary".to_string(), FieldType::from(ValueType::Utf8)),
		("id".to_string(), FieldType::from(id_type)),
		("value".to_string(), FieldType::from(dictionary.value_type.clone())),
	])
}

fn build_result_rows(
	namespace: &Namespace,
	dictionary: &Dictionary,
	id_values: Vec<Value>,
	values: Vec<Value>,
) -> Vec<Row> {
	id_values
		.into_iter()
		.zip(values)
		.map(|(id, value)| {
			overlay_row([
				Value::Utf8(namespace.name().to_string()),
				Value::Utf8(dictionary.name.clone()),
				id,
				value,
			])
		})
		.collect()
}

fn build_id_values(ids: &[DictionaryEntryId], id_type: &ValueType) -> Vec<Value> {
	ids.iter()
		.map(|id| match (id_type, id) {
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
		})
		.collect()
}
