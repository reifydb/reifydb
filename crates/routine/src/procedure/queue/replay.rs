// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::interface::store::SingleVersionGet;
use reifydb_model::{
	interface::catalog::queue::{Queue, decode_queue_item_state},
	key::queue::QueueItemStateKey,
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, QueueError, RoutineError},
	output::ProcedureOutput,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	queue::scheduling::{ReplayOutcome, apply_replay_transition, counters::queue_partition_counters},
	single::SingleTransaction,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		partition::Partition,
		row_number::RowNumber,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::procedure::{
	identity::set_attribute::extract_args,
	named_columns,
	queue::{require_command_transaction, resolve_queue_by_name, utf8_arg},
	single_row_output,
};

const PROCEDURE: &str = "queue::replay";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::replay"));

pub struct QueueReplay;

impl Default for QueueReplay {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueReplay {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for QueueReplay {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(named_columns(&[
			("queue", TypeSpec::bare(ValueType::Utf8)),
			("item", TypeSpec::bare(ValueType::Uint64)),
			("state", TypeSpec::bare(ValueType::Utf8)),
		]))
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueReplay {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(name = "queue::replay", level = "debug", skip_all)]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 2)?;
		let queue_name = utf8_arg(PROCEDURE, &args[0], 0)?;
		let row = row_number_arg(&args[1], 1)?;

		let queue = resolve_queue_by_name(ctx.catalog, &mut *ctx.tx, &queue_name, &ctx.fragment)?;

		let single = ctx.tx.single().clone();
		let context = ctx.tx.context().clone();

		let fragment = ctx.fragment.clone();
		let unknown = || -> RoutineError {
			QueueError::ReplayUnknownItem {
				procedure: PROCEDURE,
				fragment: fragment.clone(),
				queue: queue_name.clone(),
				item: row.0,
			}
			.into()
		};

		let Some((partition, key_hash)) = locate(&context, &single, &queue, row)? else {
			return Err(unknown());
		};

		ctx.tx.start_lasting_save()?;
		let state = match apply_replay_transition(&context, &single, queue.id, partition, row, key_hash)? {
			ReplayOutcome::Ready => "ready",
			ReplayOutcome::Parked => "parked",
			ReplayOutcome::Unknown => return Err(unknown()),
			ReplayOutcome::Unreadable => {
				return Err(RoutineError::ProcedureExecutionFailed {
					procedure: Fragment::internal(PROCEDURE),
					reason: format!("the scheduling state of item {} is unreadable", row.0),
				});
			}
			ReplayOutcome::NotDead(status) => {
				return Err(QueueError::ReplayNotDead {
					procedure: PROCEDURE,
					fragment: fragment.clone(),
					queue: queue_name.clone(),
					item: row.0,
					status: format!("{status:?}").to_lowercase(),
				}
				.into());
			}
		};

		Ok(single_row_output([
			("queue", Value::Utf8(queue_name)),
			("item", Value::Uint64(row.0)),
			("state", Value::Utf8(state.to_string())),
		]))
	}
}

fn row_number_arg(value: &Value, argument_index: usize) -> Result<RowNumber, RoutineError> {
	let item = match value {
		Value::Int8(v) => i128::from(*v),
		Value::Int16(v) => i128::from(*v),
		Value::Int32(v) => i128::from(*v),
		Value::Int64(v) => i128::from(*v),
		Value::Uint8(v) => i128::from(*v),
		Value::Uint16(v) => i128::from(*v),
		Value::Uint32(v) => i128::from(*v),
		Value::Uint64(v) => i128::from(*v),
		other => {
			return Err(RoutineError::ProcedureInvalidArgumentType {
				procedure: Fragment::internal(PROCEDURE),
				argument_index,
				expected: vec![ValueType::Int32, ValueType::Int64, ValueType::Uint64],
				actual: ArgumentType::of(other),
			});
		}
	};

	if item < 1 || item > i128::from(u64::MAX) {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: format!("item must be a positive row number, got {item}"),
		});
	}

	Ok(RowNumber(item as u64))
}

fn locate(
	context: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: &Queue,
	row: RowNumber,
) -> Result<Option<(Partition, Option<u64>)>, RoutineError> {
	let store = single.read_store();
	let partitions: Vec<Partition> = queue_partition_counters(context, single, queue.id)?
		.into_iter()
		.map(|(partition, _)| partition)
		.collect();
	let keys: Vec<_> = partitions
		.iter()
		.map(|partition| QueueItemStateKey::encoded(queue.id, partition.clone(), row))
		.collect();
	let states = SingleVersionGet::get(&store, context, &keys)?;
	for (partition, stored) in partitions.into_iter().zip(states) {
		let Some(stored) = stored else {
			continue;
		};
		let key_hash = decode_queue_item_state(EncodedPodRow::view(&stored.bytes))
			.and_then(|state| queue.ordered_by().is_some().then_some(state.key_hash));
		return Ok(Some((partition, key_hash)));
	}
	Ok(None)
}
