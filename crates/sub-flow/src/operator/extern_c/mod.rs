// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::UnsafeCell,
	collections::HashMap,
	ffi::c_void,
	panic::{AssertUnwindSafe, catch_unwind},
	process::abort,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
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
	operator::{
		EmittedDiffs, HostOperator, OperatorOutput, TargetedDiffs, apply::declared_layout, host::HostContext,
	},
	timer::Timer,
};
use reifydb_sdk::{
	common::extern_c::wire::{
		buffer::ExternCBuffer,
		callbacks::builder::{EMIT_TARGET_ALL, EmitDiffKind},
		status::{EXTERN_C_OK, EXTERN_C_SAMPLE_NO_DATA},
	},
	error::SdkError,
	flow::{
		extern_c::wire::change::ExternCChange,
		operator::extern_c::{
			binding::{arena::Arena, marshal::InputShapes},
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
	value::{constraint::TypeConstraint, datetime::DateTime, value_type::ValueType},
};
use tracing::{Span, error, field, instrument};

use crate::operator::extern_c::output::OutputShape;

mod output;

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
	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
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
		Span::current().record("output_diff_count", diffs.diff_count());
		Ok(OperatorOutput::targeted(diffs, change.changed_at))
	}

	#[instrument(name = "flow::extern_c::on_timer", level = "trace", skip_all, fields(
		operator_id = self.operator_id.0,
		output_diff_count = field::Empty
	))]
	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<OperatorOutput>, ValueError> {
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
		Span::current().record("output_diff_count", diffs.diff_count());
		if diffs.is_empty() {
			return Ok(None);
		}
		Ok(Some(OperatorOutput::targeted(diffs, timer.due)))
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
			let is_id = matches!(column.field_type.value_type, ValueType::DictionaryId(_));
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

	fn drain_emitted_diffs(&self, at: DateTime) -> Result<TargetedDiffs, ValueError> {
		let emitted = self.builder_registry.drain();
		if emitted.is_empty() {
			return Ok(TargetedDiffs::All(Diffs::new()));
		}
		let Some(output) = self.output.as_ref() else {
			return internal_err!(
				"extern-C operator {} emitted rows without an output layout",
				self.operator_id.0
			);
		};
		let mut diffs = EmittedDiffs::default();
		for diff in emitted {
			let list = match diff.target {
				EMIT_TARGET_ALL => diffs.all(),
				member => match u8::try_from(member) {
					Ok(member) => diffs.member(member),
					Err(_) => {
						return internal_err!(
							"extern-C operator {} emitted to member {} which is out of range",
							self.operator_id.0,
							member
						);
					}
				},
			};
			list.push(emitted_diff(output, diff, at)?);
		}
		diffs.take(self.operator_id)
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
