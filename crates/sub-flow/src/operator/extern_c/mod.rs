// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::UnsafeCell,
	collections::HashMap,
	ffi::c_void,
	panic::{AssertUnwindSafe, catch_unwind},
	process::abort,
	str::from_utf8,
};

use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, RowShape, RowShapeField},
	view::Row,
	wire::encode_shape,
};
use reifydb_core::{
	common::OperatorClass,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
		flow::{OperatorCapability, from_bitmask},
	},
	internal_err,
	metrics::heap::{DropCounts, OperatorSample, StateMemory},
};
use reifydb_extension::{
	callbacks::extern_c::builder::{BuilderRegistry, EmittedDiff, EmittedRows, with_registry},
	operator::{
		callbacks::extern_c::{
			context::{ExternCHostContext, new_extern_c_context},
			create_host_callbacks,
		},
		extern_c::loader::extract_column_defs,
	},
};
use reifydb_flow_async::{
	operator::{HostOperator, TimedOutput, apply::declared_layout, host::HostContext},
	timer::Timer,
};
use reifydb_sdk::{
	common::extern_c::wire::{
		buffer::ExternCBuffer,
		callbacks::builder::EmitDiffKind,
		status::{EXTERN_C_OK, EXTERN_C_SAMPLE_NO_DATA},
	},
	error::SdkError,
	flow::{
		extern_c::wire::change::ExternCChange,
		operator::extern_c::{
			binding::{
				arena::Arena,
				marshal::{InputShapes, field_constraint},
			},
			wire::{
				context::ExternCContextRaw, descriptor::ExternCOperatorDescriptor,
				state::ExternCStateUsage, vtable::ExternCOperatorVTable,
			},
		},
	},
};
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	error::ValueError,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, dictionary::DictionaryId,
		system_columns::SystemColumn, value_type::ValueType,
	},
};
use smallvec::SmallVec;
use tracing::{Span, error, field, instrument};

thread_local! {
	static EXTERN_C_MARSHAL_ARENA: UnsafeCell<Arena> = UnsafeCell::new(Arena::new());
}

pub struct ExternCOperatorHandle {
	capabilities: Box<[OperatorCapability]>,
	class: OperatorClass,

	vtable: ExternCOperatorVTable,

	instance: *mut c_void,

	operator_id: OperatorId,

	builder_registry: BuilderRegistry,
	output_columns: Vec<(String, TypeConstraint)>,
	dictionaries: Vec<(String, String)>,
	bound: Option<(Option<RowLayout>, Option<RowLayout>)>,
	input: Option<InputShapes>,
	output: Option<OutputShape>,
}

struct OutputShape {
	layout: RowLayout,
	shape: RowShape,
	bytes: Vec<u8>,
}

impl OutputShape {
	fn new(layout: RowLayout, id_types: &HashMap<DictionaryId, ValueType>) -> Result<Self, ValueError> {
		let fields = layout
			.user_columns()
			.map(|column| {
				Ok(RowShapeField::new(
					column.name.clone(),
					field_constraint(&column.name, &column.field_type, id_types)?,
				))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let shape = RowShape::new(RowFamily::Operator, fields);
		let bytes = encode_shape(&shape).map_err(|err| SdkError::Other(err.to_string()))?;
		Ok(Self {
			layout,
			shape,
			bytes,
		})
	}

	fn buffer(&self) -> ExternCBuffer {
		ExternCBuffer {
			ptr: self.bytes.as_ptr(),
			len: self.bytes.len(),
			cap: 0,
		}
	}

	fn rows(&self, rows: &EmittedRows, at: DateTime) -> Result<Vec<Row>, ValueError> {
		(0..rows.len()).map(|index| self.row(rows, index, at)).collect()
	}

	fn row(&self, rows: &EmittedRows, index: usize, at: DateTime) -> Result<Row, ValueError> {
		let bytes = rows.row(index);
		check_row(&self.shape, bytes)?;
		let values = self
			.layout
			.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Value::Uint64(rows.row_numbers[index]),
				Some(SystemColumn::CreatedAt | SystemColumn::UpdatedAt) => Value::DateTime(at),
				Some(SystemColumn::Time) => Value::DateTime(DateTime::from_nanos(rows.times[index])),
				Some(_) => Value::none_of(column_type(&column.field_type.value_type)),
				None => match self.shape.find_field_index(&column.name) {
					Some(field) if self.shape.is_defined(bytes, field) => {
						self.shape.get_value(bytes, field)
					}
					_ => Value::none_of(column_type(&column.field_type.value_type)),
				},
			})
			.collect();
		Ok(Row::new(SmallVec::new(), values))
	}
}

fn column_type(value_type: &Option<ValueType>) -> ValueType {
	value_type.as_ref().map(ValueType::inner_type).cloned().unwrap_or(ValueType::Any)
}

fn check_row(shape: &RowShape, row: &[u8]) -> Result<(), ValueError> {
	if row.len() < shape.total_static_size() {
		return internal_err!(
			"extern-C operator emitted a {} byte row, short of the {} byte static section",
			row.len(),
			shape.total_static_size()
		);
	}
	for (index, field) in shape.fields().iter().enumerate() {
		let field_type = field.constraint.get_type().inner_type().clone();
		let dynamic = matches!(
			&field_type,
			ValueType::Utf8 | ValueType::Blob | ValueType::Any | ValueType::Digest { .. }
		);
		if !dynamic || !shape.is_defined(row, index) {
			continue;
		}
		let at = field.offset as usize;
		let offset = u32::from_le_bytes([row[at], row[at + 1], row[at + 2], row[at + 3]]) as usize;
		let len = u32::from_le_bytes([row[at + 4], row[at + 5], row[at + 6], row[at + 7]]) as usize;
		let start = shape.dynamic_section_start() + offset;
		let Some(cell) = start.checked_add(len).and_then(|end| row.get(start..end)) else {
			return internal_err!("extern-C operator emitted field {} past the end of its row", field.name);
		};
		if field_type == ValueType::Utf8 && from_utf8(cell).is_err() {
			return internal_err!("extern-C operator emitted field {} as invalid utf8", field.name);
		}
	}
	Ok(())
}

impl ExternCOperatorHandle {
	pub fn new(
		descriptor: ExternCOperatorDescriptor,
		class: OperatorClass,
		instance: *mut c_void,
		operator_id: OperatorId,
	) -> Self {
		let vtable = descriptor.vtable;
		let capabilities = from_bitmask(descriptor.capabilities).into_boxed_slice();
		// SAFETY: the descriptor comes from the loaded library, whose column buffers stay mapped while it is
		// loaded.
		let outputs = unsafe { extract_column_defs(&descriptor.output_columns) };
		let output_columns =
			outputs.iter().map(|column| (column.name.clone(), column.field_type.clone())).collect();
		let dictionaries = outputs
			.iter()
			.filter_map(|column| column.dictionary_of.clone().map(|input| (column.name.clone(), input)))
			.collect();

		Self {
			capabilities,
			output_columns,
			dictionaries,
			class,
			vtable,
			instance,
			operator_id,
			builder_registry: BuilderRegistry::new(),
			bound: None,
			input: None,
			output: None,
		}
	}
}

// SAFETY: ExternCOperatorHandle is only accessed from a single actor at a time.
unsafe impl Send for ExternCOperatorHandle {}

impl Drop for ExternCOperatorHandle {
	fn drop(&mut self) {
		if !self.instance.is_null() {
			unsafe { (self.vtable.destroy)(self.instance) };
		}
	}
}

#[inline]
#[instrument(name = "flow::extern_c::marshal", level = "trace", skip_all)]
fn marshal_input(arena: &mut Arena, change: &Change, shapes: &mut InputShapes) -> Result<ExternCChange, ValueError> {
	arena.marshal_change(change, shapes)
}

#[inline]
#[instrument(name = "flow::extern_c::vtable_call", level = "trace", skip_all, fields(operator_id = operator_id.0))]
fn call_vtable(
	vtable: &ExternCOperatorVTable,
	instance: *mut c_void,
	extern_c_ctx_ptr: *mut ExternCContextRaw,
	extern_c_input: &ExternCChange,
	operator_id: OperatorId,
) -> i32 {
	// SAFETY: vtable and instance come from the descriptor of the loaded operator and stay valid until
	// ExternCOperatorHandle::drop calls destroy; extern_c_ctx_ptr and extern_c_input point at caller-owned values
	// that outlive the call, and the host holds no Rust borrow of either while the guest runs.
	let result = catch_unwind(AssertUnwindSafe(|| unsafe {
		(vtable.apply)(instance, extern_c_ctx_ptr, extern_c_input)
	}));

	match result {
		Ok(code) => code,
		Err(panic_info) => {
			let msg = if let Some(s) = panic_info.downcast_ref::<&str>() {
				s.to_string()
			} else if let Some(s) = panic_info.downcast_ref::<String>() {
				s.clone()
			} else {
				"Unknown panic".to_string()
			};
			error!(operator_id = operator_id.0, "extern-C operator panicked during apply: {}", msg);
			abort();
		}
	}
}

impl HostOperator for ExternCOperatorHandle {
	fn id(&self) -> OperatorId {
		self.operator_id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		&self.capabilities
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		declared_layout(self.output_columns.iter().map(|(name, constraint)| (name.as_str(), constraint)))
	}

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		self.dictionaries.clone()
	}

	fn bind_layouts(&mut self, input: Option<RowLayout>, output: Option<RowLayout>) -> Result<(), ValueError> {
		self.bound = Some((input, output));
		self.input = None;
		self.output = None;
		Ok(())
	}

	#[instrument(name = "flow::extern_c::apply", level = "trace", skip_all, fields(
		operator_id = self.operator_id.0,
		input_diff_count = change.diffs.len(),
		output_diff_count = field::Empty
	))]
	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		self.resolve_shapes(host)?;
		let Some(shapes) = self.input.as_mut() else {
			return internal_err!("extern-C operator {} has no input layout", self.operator_id.0);
		};
		// SAFETY: the arena is thread-local and the previous apply's guest call has returned, so
		// no pointer into it is still live when it is cleared and re-borrowed.
		EXTERN_C_MARSHAL_ARENA.with(|cell| unsafe { (*cell.get()).clear() });
		let extern_c_input = EXTERN_C_MARSHAL_ARENA
			.with(|cell| marshal_input(unsafe { &mut *cell.get() }, &change, shapes))?;

		let at = host.batch_time();
		let output_shape = self.output_buffer();
		let mut host_ctx = ExternCHostContext::new(host, self.class);
		let mut extern_c_ctx =
			new_extern_c_context(&mut host_ctx, self.operator_id, create_host_callbacks(), output_shape);
		let extern_c_ctx_ptr = &raw mut extern_c_ctx;

		let result_code = with_registry(&self.builder_registry, || {
			call_vtable(&self.vtable, self.instance, extern_c_ctx_ptr, &extern_c_input, self.operator_id)
		});

		if let Some(failure) = host_ctx.take_failure() {
			let _ = self.builder_registry.drain();
			return Err(failure);
		}

		if result_code != 0 {
			let _ = self.builder_registry.drain();
			return Err(SdkError::Other(format!(
				"extern-C operator apply failed with code: {}",
				result_code
			))
			.into());
		}

		let diffs = self.drain_emitted_diffs(at)?;
		Span::current().record("output_diff_count", diffs.len());
		Ok(Change::from_flow(self.operator_id, change.version, diffs, change.changed_at))
	}

	#[instrument(name = "flow::extern_c::on_timer", level = "trace", skip_all, fields(
		operator_id = self.operator_id.0,
		output_diff_count = field::Empty
	))]
	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		self.resolve_shapes(host)?;
		let key = timer.key.as_ref();

		let at = host.batch_time();
		let output_shape = self.output_buffer();
		let mut host_ctx = ExternCHostContext::new(host, self.class);
		let mut extern_c_ctx =
			new_extern_c_context(&mut host_ctx, self.operator_id, create_host_callbacks(), output_shape);
		let extern_c_ctx_ptr = &raw mut extern_c_ctx;

		// SAFETY: vtable and instance come from the descriptor of the loaded operator and stay valid until
		// Drop calls destroy; extern_c_ctx_ptr is a local ExternCContextRaw with no Rust borrow of it live
		// during the call, and key's ptr/len describe a slice of `timer`, which outlives the call.
		let result_code = self.invoke_under_panic_guard("on_timer", || unsafe {
			(self.vtable.on_timer)(
				self.instance,
				extern_c_ctx_ptr,
				timer.due.to_order(),
				timer.kind as u8,
				key.as_ptr(),
				key.len(),
			)
		});

		if let Some(failure) = host_ctx.take_failure() {
			let _ = self.builder_registry.drain();
			return Err(failure);
		}

		if result_code < 0 {
			let _ = self.builder_registry.drain();
			return Err(SdkError::Other(format!(
				"extern-C operator on_timer failed with code: {}",
				result_code
			))
			.into());
		}

		let diffs = self.drain_emitted_diffs(at)?;
		Span::current().record("output_diff_count", diffs.len());
		if diffs.is_empty() {
			return Ok(None);
		}
		Ok(Some(TimedOutput::new(diffs, timer.due)))
	}

	fn sample(&self) -> Option<OperatorSample> {
		let mut usage = ExternCStateUsage::default();
		// SAFETY: vtable and instance come from the descriptor of the loaded operator and stay valid until
		// Drop calls destroy; `usage` is an initialised local, exclusively borrowed for the call.
		match unsafe { (self.vtable.sample)(self.instance, &mut usage) } {
			EXTERN_C_OK => Some(sample_from_usage(&usage)),
			EXTERN_C_SAMPLE_NO_DATA => None,
			code => {
				error!(
					operator_id = self.operator_id.0,
					code, "extern-C operator failed to report state usage"
				);
				None
			}
		}
	}
}

fn sample_from_usage(usage: &ExternCStateUsage) -> OperatorSample {
	OperatorSample {
		drops: DropCounts {
			inserts_past_seal: (usage.dropped_inserts_past_seal_present != 0)
				.then_some(usage.dropped_inserts_past_seal),
			updates_past_seal: (usage.dropped_updates_past_seal_present != 0)
				.then_some(usage.dropped_updates_past_seal),
			removes_past_seal: (usage.dropped_removes_past_seal_present != 0)
				.then_some(usage.dropped_removes_past_seal),
			rows_in_sealed_windows: (usage.dropped_rows_in_sealed_windows_present != 0)
				.then_some(usage.dropped_rows_in_sealed_windows),
			changes_past_immutable: (usage.dropped_changes_past_immutable_present != 0)
				.then_some(usage.dropped_changes_past_immutable),
			refused_session_rows: (usage.dropped_refused_session_rows_present != 0)
				.then_some(usage.dropped_refused_session_rows),
			removes_of_forgotten_distinct: (usage.dropped_removes_of_forgotten_distinct_present != 0)
				.then_some(usage.dropped_removes_of_forgotten_distinct),
		},
		memory: (usage.memory_present != 0).then(|| {
			StateMemory::new(Count::new(usage.state_entries), ByteSize::from_bytes(usage.state_bytes))
		}),
		row_number_cache: (usage.row_number_cache_present != 0).then(|| {
			StateMemory::new(
				Count::new(usage.row_number_entries),
				ByteSize::from_bytes(usage.row_number_bytes),
			)
		}),
	}
}

impl ExternCOperatorHandle {
	fn resolve_shapes(&mut self, host: &mut dyn HostContext) -> Result<(), ValueError> {
		let Some((input, output)) = self.bound.take() else {
			return Ok(());
		};
		let mut id_types = HashMap::new();
		for column in input.iter().chain(output.iter()).flat_map(|layout| layout.user_columns()) {
			let is_id = column.field_type.value_type.as_ref().map(ValueType::inner_type)
				== Some(&ValueType::DictionaryId);
			let Some(dictionary) = column.field_type.dictionary_id.filter(|_| is_id) else {
				continue;
			};
			if id_types.contains_key(&dictionary) {
				continue;
			}
			let Some(id_type) = host.dictionary_id_type(dictionary) else {
				return internal_err!(
					"extern-C operator {} reads dictionary {:?} that the catalog does not hold",
					self.operator_id.0,
					dictionary
				);
			};
			id_types.insert(dictionary, id_type);
		}
		self.input = input.map(|layout| InputShapes::new(layout, &id_types)).transpose()?;
		self.output = output.map(|layout| OutputShape::new(layout, &id_types)).transpose()?;
		Ok(())
	}

	fn output_buffer(&self) -> ExternCBuffer {
		self.output.as_ref().map_or(ExternCBuffer::empty(), OutputShape::buffer)
	}

	fn drain_emitted_diffs(&self, at: DateTime) -> Result<Diffs, ValueError> {
		let emitted = self.builder_registry.drain();
		if emitted.is_empty() {
			return Ok(Diffs::new());
		}
		let Some(output) = self.output.as_ref() else {
			return internal_err!(
				"extern-C operator {} emitted rows without an output layout",
				self.operator_id.0
			);
		};
		emitted.into_iter().map(|diff| emitted_diff(output, diff, at)).collect()
	}

	#[inline]
	fn invoke_under_panic_guard<F>(&self, op: &'static str, call: F) -> i32
	where
		F: FnOnce() -> i32,
	{
		with_registry(&self.builder_registry, || {
			let result = catch_unwind(AssertUnwindSafe(call));
			match result {
				Ok(code) => code,
				Err(panic_info) => {
					let msg = if let Some(s) = panic_info.downcast_ref::<&str>() {
						s.to_string()
					} else if let Some(s) = panic_info.downcast_ref::<String>() {
						s.clone()
					} else {
						"Unknown panic".to_string()
					};
					error!(
						operator_id = self.operator_id.0,
						"extern-C operator panicked during {}: {}", op, msg
					);
					abort();
				}
			}
		})
	}
}

fn emitted_diff(output: &OutputShape, diff: EmittedDiff, at: DateTime) -> Result<Diff, ValueError> {
	let side = |rows: Option<EmittedRows>| -> Result<Vec<Row>, ValueError> {
		match rows {
			Some(rows) => output.rows(&rows, at),
			None => Ok(Vec::new()),
		}
	};
	Ok(match diff.kind {
		EmitDiffKind::Insert => Diff::insert(side(diff.post)?),
		EmitDiffKind::Update => Diff::update(side(diff.pre)?, side(diff.post)?),
		EmitDiffKind::Remove => Diff::remove(side(diff.pre)?),
	})
}

#[cfg(test)]
mod tests;
