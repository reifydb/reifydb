// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	ops::Bound,
	slice,
	sync::{Arc, LazyLock},
};

use ethnum::I256;
use postcard::{from_bytes, to_allocvec};
use reifydb_codec::{
	key::encoded::EncodedKeyRange,
	row::{pod::EncodedPodRow, queue::EncodedQueueRow, shape::RowShape},
};
use reifydb_core::{
	error::CoreError,
	interface::{
		catalog::{
			dictionary::Dictionary,
			queue::{
				Queue, QueueItemStatus, decode_queue_item_state, decode_queue_partition_counters,
				encode_queue_item_state, encode_queue_partition_counters,
			},
		},
		store::{MultiVersionRow, SingleVersionRangeRev},
	},
	internal_error,
	key::{
		any::TaggedKey,
		queue::{QueueDueKey, QueueItemStateKey, QueuePartitionKey},
		row::RowKey,
	},
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction::{queue::scheduling::partition_counters_page, single::SingleTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		decimal::{
			Decimal,
			widen::{integer_digits, widened_decimal},
		},
		dictionary::DictionaryEntryId,
		digest::Digest,
		duration::Duration,
		partition::Partition,
		queue::claim_count::ClaimCount,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::{Span, debug, field::Empty, instrument};

use crate::procedure::{
	identity::set_attribute::extract_args,
	named_columns, overlay_row,
	queue::{require_command_transaction, resolve_queue_by_name, token::ClaimToken, utf8_arg},
};

const PROCEDURE: &str = "queue::claim";
const CONTENTION_RETRIES: usize = 3;

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::claim"));

pub struct QueueClaim;

impl Default for QueueClaim {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueClaim {
	pub fn new() -> Self {
		Self
	}
}

struct Lease {
	partition: Partition,
	row: RowNumber,
	attempt: u32,
	deadline: DateTime,
}

impl Procedure for QueueClaim {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueClaim {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(
		name = "queue::claim",
		level = "debug",
		skip_all,
		fields(queue = Empty, worker = Empty, requested = Empty, claimed = Empty)
	)]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 4)?;
		let worker = non_empty_utf8(&args[0], 0)?;
		let queue_name = utf8_arg(PROCEDURE, &args[1], 1)?;
		let count_max = positive_count(&args[2], 2)?;
		let lease_ttl = positive_duration(&args[3], 3)?;

		let span = Span::current();
		span.record("queue", queue_name.as_str());
		span.record("worker", worker.as_str());
		span.record("requested", count_max.count());

		let now = ctx.runtime_context.clock.now();
		let queue = resolve_queue_by_name(ctx.catalog, &mut *ctx.tx, &queue_name, &ctx.fragment)?;

		let single = ctx.tx.single().clone();

		let leases = lease_due_items(ctx, &single, &queue, &worker, count_max, lease_ttl, now)?;
		span.record("claimed", leases.len());

		claimed_columns(ctx, &queue, &worker, &leases)
	}
}

fn non_empty_utf8(value: &Value, argument_index: usize) -> Result<String, RoutineError> {
	let text = utf8_arg(PROCEDURE, value, argument_index)?;
	if text.is_empty() {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: "worker id must not be empty".to_string(),
		});
	}
	Ok(text)
}

fn positive_count(value: &Value, argument_index: usize) -> Result<ClaimCount, RoutineError> {
	let count = match value {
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

	if count < 1 {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: format!("max_n must be at least 1, got {count}"),
		});
	}

	Ok(ClaimCount::new(count.min(i128::from(u32::MAX)) as u32))
}

fn positive_duration(value: &Value, argument_index: usize) -> Result<Duration, RoutineError> {
	match value {
		Value::Duration(duration) if duration.is_positive() => Ok(*duration),
		Value::Duration(_) => Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: "lease ttl must be positive".to_string(),
		}),
		other => Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(PROCEDURE),
			argument_index,
			expected: vec![ValueType::Duration],
			actual: ArgumentType::of(other),
		}),
	}
}

fn lease_due_items(
	ctx: &mut ProcedureContext<'_, '_>,
	single: &SingleTransaction,
	queue: &Queue,
	worker: &str,
	count_max: ClaimCount,
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let context = ctx.tx.context().clone();
	let mut leases = Vec::new();
	for range in worker_partition_walk(queue, worker) {
		let mut next = Some(range);
		while let Some(range) = next {
			let page = partition_counters_page(&context, single, range)?;
			for (partition, counters) in page.counters {
				if leases.len() >= count_max.count() as usize {
					return Ok(leases);
				}
				if counters.depth == 0 {
					continue;
				}

				let need = count_max.count() as usize - leases.len();
				leases.extend(lease_from_partition(
					ctx, single, queue, partition, need, lease_ttl, now,
				)?);
			}
			next = page.next;
		}
	}

	Ok(leases)
}

fn worker_partition_walk(queue: &Queue, worker: &str) -> [EncodedKeyRange; 2] {
	#[allow(clippy::disallowed_methods)]
	let start = Partition::of(&[Value::Utf8(worker.to_string())]);
	let start_key = QueuePartitionKey::encoded(queue.id, start);

	let mut from_start = QueuePartitionKey::queue_scan(queue.id).encode();
	let mut wrapped = from_start.clone();
	from_start.start = Bound::Included(start_key.clone());
	wrapped.end = Bound::Excluded(start_key);
	[from_start, wrapped]
}

fn lease_from_partition(
	ctx: &mut ProcedureContext<'_, '_>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	need: usize,
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let context = ctx.tx.context().clone();
	for _ in 0..=CONTENTION_RETRIES {
		let candidates = due_candidates(&context, single, queue, partition, now, need)?;
		if candidates.is_empty() {
			return Ok(Vec::new());
		}

		let readable = readable_candidates(ctx, queue, &candidates)?;
		if readable.is_empty() {
			return Ok(Vec::new());
		}

		let leases = lease_candidates(&context, single, queue, partition, &readable, lease_ttl, now)?;
		if !leases.is_empty() {
			return Ok(leases);
		}
	}

	Ok(Vec::new())
}

fn readable_candidates(
	ctx: &mut ProcedureContext<'_, '_>,
	queue: &Queue,
	candidates: &[RowNumber],
) -> Result<Vec<RowNumber>, RoutineError> {
	let keys: Vec<TaggedKey> = candidates.iter().map(|row| RowKey::new(queue.id, *row).into()).collect();
	let stored = ctx.tx.get(&keys)?;
	let mut readable = Vec::with_capacity(candidates.len());
	for (row, stored) in candidates.iter().zip(stored) {
		if stored.is_some() {
			readable.push(*row);
		} else {
			debug!(
				queue = queue.id.0,
				item = row.0,
				"the item row is not visible to this claim yet; leaving it for a later one"
			);
		}
	}

	Ok(readable)
}

#[instrument(name = "queue::claim::scan", level = "trace", skip_all, fields(queue = queue.id.0, partition = partition.0))]
fn due_candidates(
	context: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	now: DateTime,
	need: usize,
) -> Result<Vec<RowNumber>, RoutineError> {
	let store = single.read_store();
	let batch = SingleVersionRangeRev::range_rev_batch(
		&store,
		context,
		QueueDueKey::partition_scan(queue.id, partition).encode(),
		need as u64,
	)?;

	Ok(batch.items
		.iter()
		.filter_map(|item| QueueDueKey::decode(&item.key))
		.take_while(|due| due.due <= now)
		.map(|due| due.row)
		.collect())
}

fn lease_candidates(
	context: &Arc<TransactionContext>,
	single: &SingleTransaction,
	queue: &Queue,
	partition: Partition,
	candidates: &[RowNumber],
	lease_ttl: Duration,
	now: DateTime,
) -> Result<Vec<Lease>, RoutineError> {
	let lock_key = QueuePartitionKey::new(queue.id, partition);
	let mut tx = single.begin_command_ranged(
		context,
		[&lock_key.encode()],
		vec![
			QueueItemStateKey::partition_scan(queue.id, partition).encode(),
			QueueDueKey::partition_scan(queue.id, partition).encode(),
		],
	)?;

	let mut keys: Vec<TaggedKey> =
		candidates.iter().map(|row| QueueItemStateKey::new(queue.id, partition, *row).into()).collect();
	keys.push(lock_key.clone().into());
	tx.get(&keys)?;

	let mut leases = Vec::new();
	for row in candidates {
		let state_key = QueueItemStateKey::new(queue.id, partition, *row);
		let Some(stored) = tx.get(slice::from_ref(&state_key))?.remove(0) else {
			continue;
		};
		let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
			continue;
		};
		if state.status != QueueItemStatus::Ready || state.due() > now {
			continue;
		}

		let due = state.due();
		let deadline = now.add_duration(&lease_ttl)?;

		state.status = QueueItemStatus::Leased;
		state.attempt += 1;
		state.lease_deadline = Some(deadline);

		tx.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
		tx.remove(slice::from_ref(&QueueDueKey::new(queue.id, partition, due, *row)))?;

		leases.push(Lease {
			partition,
			row: *row,
			attempt: state.attempt,
			deadline,
		});
	}

	if !leases.is_empty() {
		let mut counters = tx
			.get(slice::from_ref(&lock_key))?
			.remove(0)
			.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
			.unwrap_or_default();
		counters.depth = counters.depth.saturating_sub(leases.len() as u64);
		counters.in_flight += leases.len() as u64;
		tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&counters))])?;
	}

	tx.commit()?;

	Ok(leases)
}

fn claimed_columns(
	ctx: &mut ProcedureContext<'_, '_>,
	queue: &Queue,
	worker: &str,
	leases: &[Lease],
) -> Result<ProcedureOutput, RoutineError> {
	let mut tokens = Vec::with_capacity(leases.len());
	let mut items = Vec::with_capacity(leases.len());
	let mut attempts = Vec::with_capacity(leases.len());
	let mut deadlines = Vec::with_capacity(leases.len());
	let mut dictionaries: Vec<Option<Dictionary>> = Vec::with_capacity(queue.columns.len());
	for column in &queue.columns {
		dictionaries.push(match column.dictionary_id {
			Some(id) => ctx.catalog.find_dictionary(ctx.tx, id)?,
			None => None,
		});
	}
	let mut payloads: Vec<Payload> = queue
		.columns
		.iter()
		.zip(&dictionaries)
		.map(|(column, dictionary)| {
			let stored = match dictionary {
				Some(_) => TypeSpec {
					value_type: ValueType::dictionary_id(TypeSpec::bare(
						column.constraint.get_type(),
					)),
					optional: column.constraint.is_optional(),
				},
				None => constraint_type_spec(&column.constraint),
			};
			Payload::new(stored, leases.len())
		})
		.collect();

	let keys: Vec<TaggedKey> = leases.iter().map(|lease| RowKey::new(queue.id, lease.row).into()).collect();
	let rows = ctx.tx.get(&keys)?;

	for (lease, stored) in leases.iter().zip(rows) {
		tokens.push(ClaimToken {
			queue: queue.id,
			partition: lease.partition,
			row: lease.row,
			attempt: lease.attempt,
			worker: worker.to_string(),
		}
		.format());
		items.push(lease.row.0);
		attempts.push(lease.attempt);
		deadlines.push(lease.deadline);

		push_payload(ctx, queue, stored, &mut payloads)?;
	}

	let mut columns = named_columns(&[
		("token", TypeSpec::bare(ValueType::Utf8)),
		("item", TypeSpec::bare(ValueType::Uint64)),
		("attempt", TypeSpec::bare(ValueType::Uint32)),
		("deadline", TypeSpec::bare(ValueType::DateTime)),
	]);
	let mut payload_values: Vec<Vec<Value>> = Vec::with_capacity(queue.columns.len());

	for ((column, payload), dictionary) in queue.columns.iter().zip(payloads).zip(&dictionaries) {
		let values = match dictionary {
			Some(dictionary) => resolve_dictionary(
				dictionary,
				payload,
				constraint_type_spec(&column.constraint),
				|ids| ctx.tx.get_from_dictionary(dictionary, ids),
			)?,
			None => payload.finish().1,
		};
		payload_values.push(values);
		columns.push((column.name.clone(), constraint_type_spec(&column.constraint)));
	}
	columns.push((SystemColumn::RowNumbers.name().to_string(), TypeSpec::bare(SystemColumn::RowNumbers.ty())));

	let rows = tokens
		.into_iter()
		.zip(items)
		.zip(attempts)
		.zip(deadlines)
		.enumerate()
		.map(|(index, (((token, item), attempt), deadline))| {
			overlay_row(
				[
					Value::Utf8(token),
					Value::Uint64(item),
					Value::Uint32(attempt),
					Value::DateTime(deadline),
				]
				.into_iter()
				.chain(payload_values.iter().map(|values| values[index].clone()))
				.chain([Value::Uint64(item)]),
			)
		})
		.collect();

	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

fn push_payload(
	ctx: &mut ProcedureContext<'_, '_>,
	queue: &Queue,
	stored: Option<MultiVersionRow<TaggedKey>>,
	payloads: &mut [Payload],
) -> Result<(), RoutineError> {
	let Some(stored) = stored else {
		for payload in payloads.iter_mut() {
			payload.push_none();
		}
		return Ok(());
	};

	let row = EncodedQueueRow::view(&stored.bytes);
	let fingerprint = row.fingerprint();
	let Some(shape) = ctx.catalog.get_or_load_row_shape(fingerprint, &mut *ctx.tx)? else {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: format!("row shape {fingerprint:?} not found for queue {}", queue.name),
		});
	};

	let bytes: &[u8] = stored.bytes.as_ref();
	for (index, (column, payload)) in queue.columns.iter().zip(payloads.iter_mut()).enumerate() {
		payload.push_cell(&column.name, &shape, index, bytes)?;
	}

	Ok(())
}

fn resolve_dictionary(
	dictionary: &Dictionary,
	payload: Payload,
	target: TypeSpec,
	resolve: impl FnOnce(&[DictionaryEntryId]) -> Result<Vec<Option<Value>>, ValueError>,
) -> Result<Vec<Value>, RoutineError> {
	let mut distinct: Vec<DictionaryEntryId> = Vec::new();
	let mut indexes: HashMap<u128, usize> = HashMap::new();
	let mut rows: Vec<Option<usize>> = Vec::with_capacity(payload.cells.len());
	for cell in &payload.cells {
		let Cell::Value(Value::DictionaryId(id, _)) = cell else {
			rows.push(None);
			continue;
		};
		let index = *indexes.entry(id.to_u128()).or_insert_with(|| {
			distinct.push(*id);
			distinct.len() - 1
		});
		rows.push(Some(index));
	}
	let values = match distinct.is_empty() {
		true => Vec::new(),
		false => resolve(&distinct)?,
	};
	if values.len() != distinct.len() {
		return Err(internal_error!(
			"a dictionary batch get answered {} values for {} ids",
			values.len(),
			distinct.len()
		)
		.into());
	}
	let mut found = Payload::new(target, values.len());
	let mut slots: Vec<Option<usize>> = Vec::with_capacity(values.len());
	for value in values {
		slots.push(value.map(|value| {
			found.push_value(value);
			found.cells.len() - 1
		}));
	}
	let (base, decoded) = found.finish();
	let none = Value::None {
		inner: base,
	};
	let mut out = Vec::with_capacity(rows.len());
	for row in rows {
		let Some(index) = row else {
			out.push(none.clone());
			continue;
		};
		let Some(slot) = slots[index] else {
			return Err(internal_error!(
				"dictionary {} ({:?}) has no entry for id {}",
				dictionary.name,
				dictionary.id,
				distinct[index].to_u128()
			)
			.into());
		};
		out.push(decoded[slot].clone());
	}
	Ok(out)
}

enum Cell {
	None,
	Value(Value),
	Decimal(I256),
}

struct Payload {
	base: ValueType,
	optional: bool,
	cells: Vec<Cell>,
}

impl Payload {
	fn new(stored: TypeSpec, capacity: usize) -> Self {
		let base = match &stored.value_type {
			ValueType::Enum(_) => unreachable!("enum columns are only made at the result edge"),
			other => other.clone(),
		};
		Self {
			base,
			optional: stored.optional,
			cells: Vec::with_capacity(capacity),
		}
	}

	fn get_type(&self) -> TypeSpec {
		TypeSpec {
			value_type: self.base.clone(),
			optional: self.optional,
		}
	}

	fn push_none(&mut self) {
		self.cells.push(Cell::None);
		self.optional = true;
	}

	fn push_cell(&mut self, name: &str, shape: &RowShape, index: usize, row: &[u8]) -> Result<(), ValueError> {
		if !shape.is_defined(row, index) {
			self.push_none();
			return Ok(());
		}
		let field = shape.fields()[index].constraint.get_type();
		if !decodes(&self.base, &field) {
			return Err(CoreError::FrameError {
				message: format!(
					"type mismatch for column '{}'({}): incompatible with value {}",
					name,
					self.get_type(),
					field
				),
			}
			.into());
		}
		self.push_value(shape.get_value(row, index));
		Ok(())
	}

	fn push_value(&mut self, value: Value) {
		match value {
			Value::None {
				..
			} => self.push_none(),
			Value::Decimal(decimal) => match self.base {
				ValueType::Decimal {
					..
				} => self.push_decimal(decimal),
				_ => panic!("a Decimal value does not fit the {} column it is pushed into", self.base),
			},
			Value::Any(inner) => self.push_any(*inner),
			any @ (Value::Type(_) | Value::List(..) | Value::Record(..) | Value::Tuple(..)) => {
				self.push_any(any)
			}
			Value::Digest(digest) => {
				if digest.value_type() != self.base {
					panic!(
						"a {} value does not fit the {} column it is pushed into",
						digest.value_type(),
						self.base
					);
				}
				let row = digest.encode();
				let reloaded = Digest::decode(&row)
					.unwrap_or_else(|error| panic!("corrupt Digest row {row:02x?}: {error}"));
				self.cells.push(Cell::Value(Value::Digest(Box::new(reloaded))));
			}
			plain => {
				if plain.get_type() != self.base {
					panic!(
						"a {} value does not fit the {} column it is pushed into",
						plain.get_type(),
						self.base
					);
				}
				self.cells.push(Cell::Value(plain));
			}
		}
	}

	fn push_decimal(&mut self, value: Decimal) {
		let ValueType::Decimal {
			precision,
			scale,
		} = self.base.clone()
		else {
			unreachable!("decimal cells only go to a decimal column");
		};
		if let Some(fitted) = value.fits(precision.value(), scale.value()) {
			self.cells.push(Cell::Decimal(fitted.unscaled()));
			return;
		}
		let existing: Vec<Decimal> = self
			.cells
			.iter()
			.map(|cell| {
				let unscaled = match cell {
					Cell::Decimal(unscaled) => *unscaled,
					_ => I256::ZERO,
				};
				Decimal::from_parts(unscaled, scale.value(), precision)
					.expect("a decimal builder holds only valid decimals")
			})
			.collect();
		let held = existing.iter().map(integer_digits).max().unwrap_or(0);
		let (wide_precision, wide_scale) = widened_decimal(precision, scale, held, &value);
		let round = |decimal: &Decimal| {
			decimal.round_to_scale(wide_scale.value())
				.expect("rounding never adds a whole digit past the widest value")
		};
		for (cell, decimal) in self.cells.iter_mut().zip(&existing) {
			if let Cell::Decimal(unscaled) = cell {
				*unscaled = round(decimal).unscaled();
			}
		}
		self.base = ValueType::decimal(wide_precision, wide_scale);
		self.cells.push(Cell::Decimal(round(&value).unscaled()));
	}

	fn push_any(&mut self, inner: Value) {
		if !matches!(
			self.base,
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
		) {
			unreachable!("Cannot push Any value to non-Any column");
		}
		if let Value::None {
			..
		} = inner
		{
			panic!("an Any cell can not hold a none, row {} must be a null row", self.cells.len());
		}
		let row = to_allocvec(&inner).expect("postcard serialization of a Value is total");
		let reloaded = match from_bytes(&row) {
			Ok(Value::None {
				..
			}) => panic!("corrupt Any row {row:02x?}: an encoded none, a none is a null row"),
			Ok(value) => value,
			Err(error) => panic!("corrupt Any row {row:02x?}: {error}"),
		};
		self.cells.push(Cell::Value(Value::from_any_cell(reloaded, Some(&self.base))));
	}

	fn finish(self) -> (ValueType, Vec<Value>) {
		let decimal = match self.base {
			ValueType::Decimal {
				precision,
				scale,
			} => Some((precision, scale.value())),
			_ => None,
		};
		let none = Value::None {
			inner: self.base.clone(),
		};
		let values = self
			.cells
			.into_iter()
			.map(|cell| match cell {
				Cell::None => none.clone(),
				Cell::Value(value) => value,
				Cell::Decimal(unscaled) => {
					let (precision, scale) =
						decimal.expect("decimal cells only go to a decimal column");
					Value::Decimal(
						Decimal::from_parts(unscaled, scale, precision)
							.expect("a decimal array holds only valid decimals"),
					)
				}
			})
			.collect();
		(self.base, values)
	}
}

fn constraint_type_spec(constraint: &TypeConstraint) -> TypeSpec {
	TypeSpec {
		value_type: constraint.get_type(),
		optional: constraint.is_optional(),
	}
}

fn decodes(base: &ValueType, field: &ValueType) -> bool {
	match (base, field) {
		(
			ValueType::Decimal {
				..
			},
			ValueType::Decimal {
				..
			},
		) => true,
		(
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_),
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_),
		) => true,
		_ => base == field,
	}
}

#[cfg(test)]
mod tests {
	use reifydb_core::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
	use reifydb_value::value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{ValueType, type_spec::TypeSpec},
	};

	use super::{Payload, resolve_dictionary};

	#[test]
	fn claim_of_a_dictionary_cell_whose_entry_is_missing_is_an_internal_error() {
		// A defined id with no entry is corruption; claiming it as none would hand a consumer a value that was
		// never written.
		let symbols = Dictionary {
			id: DictionaryId(1),
			namespace: NamespaceId::SYSTEM,
			name: "symbols".to_string(),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint64,
		};
		let mut payload =
			Payload::new(TypeSpec::bare(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))), 1);
		payload.push_value(Value::dictionary_id(DictionaryEntryId::U64(5), TypeSpec::bare(ValueType::Utf8)));

		let result =
			resolve_dictionary(&symbols, payload, TypeSpec::optional(ValueType::Utf8), |_| Ok(vec![None]));

		let err = format!("{:?}", result.expect_err("a missing entry must fail the claim"));
		assert!(
			err.contains("symbols") && err.contains('5'),
			"the error must name the dictionary and the id: {err}"
		);
	}
}
