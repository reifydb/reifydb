// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use reifydb_catalog::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	error::diagnostic::catalog::sumtype_variant_not_found, interface::catalog::procedure::Procedure,
	internal_error, testing::CapturedInvocation,
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled};
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::{SymbolTable, Variable, callee::Callee},
	tree::row::{eval_constant, overlay_row},
};
use reifydb_rql_plan::nodes::DispatchNode;
use reifydb_runtime::context::{clock::Instant, transaction::TransactionContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, duration::Duration, identity::IdentityId, sumtype::VariantRef},
};

use crate::{
	error::EngineError,
	vm::{
		callable::{CallSite, ProcedureCall, enforce_call_policy, invoke_procedure_routine},
		exec::call::procedure::first_unit,
		executor::symbols::populate_symbols,
		instruction::{dml::dispatch_depth::DispatchDepth, result::result_rows},
		services::Services,
		stack::ControlFlow,
		vm::{
			Vm,
			frame::{CallFrame, CallKind, Resume},
		},
	},
};

pub(crate) struct DispatchFrame {
	namespace: String,
	event: String,
	variant: String,
	variant_ref: VariantRef,
	procedures: Vec<Procedure>,
	next_handler: usize,
	handler: Option<RunningHandler>,
	event_fields: Vec<(String, Variable)>,
	event_layout: RowLayout,
	event_row: Row,
	pub(crate) previous: Arc<TransactionContext>,
	pub(crate) dispatch_depth: u8,
}

struct RunningHandler {
	name: String,
	start: Instant,
	units: Arc<Vec<Compiled>>,
	unit: usize,
}

pub(crate) fn dispatch_frame(
	vm: &Vm,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: &DispatchNode,
	params: &Params,
	previous: &Arc<TransactionContext>,
) -> Result<DispatchFrame, ValueError> {
	let dispatch_depth = vm.dispatch_depth;
	if dispatch_depth >= DispatchDepth::MAX.depth() {
		return Err(EngineError::DispatchDepthExceeded {
			max: DispatchDepth::MAX.depth(),
			variant: plan.variant_name.clone(),
		}
		.into());
	}

	let sumtype = {
		let mut tx_tmp = tx.reborrow();
		services.catalog.get_sumtype(&mut tx_tmp, plan.on_sumtype_id)?
	};

	let variant_name_lower = plan.variant_name.to_lowercase();
	let Some(variant) = sumtype.variants.iter().find(|v| v.name == variant_name_lower) else {
		return_error!(sumtype_variant_not_found(Fragment::internal(&plan.variant_name), &sumtype.name));
	};
	let variant_tag = variant.tag;

	let variant_ref = VariantRef {
		sumtype_id: plan.on_sumtype_id,
		variant_tag,
	};

	let procedures = {
		let mut tx_tmp = tx.reborrow();
		services.catalog.list_procedures_for_variant(&mut tx_tmp, variant_ref)?
	};

	let statement = tx.context().statement;
	let base = EvalContext {
		params,
		symbols: &vm.symbols,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement: &statement,
		identity: tx.identity(),
		target: None,
		take: None,
	};
	let mut event_fields = Vec::with_capacity(plan.fields.len());
	let mut event_columns = Vec::with_capacity(plan.fields.len());
	let mut event_values = Vec::with_capacity(plan.fields.len());
	for (field_name, expr) in &plan.fields {
		let eval_ctx = base.with_eval_empty();
		let (field_type, value) = eval_constant(expr, &eval_ctx)?;
		event_columns.push((field_name.to_string(), field_type.clone()));
		event_values.push(value.clone());
		event_fields.push((format!("event_{}", field_name), Variable::typed_scalar(value, field_type)));
	}
	let event_layout = RowLayout::overlay(event_columns)?;
	let event_row = overlay_row(event_values);

	tx.record_test_event(
		plan.namespace.name().to_string(),
		sumtype.name.clone(),
		plan.variant_name.clone(),
		dispatch_depth,
		event_layout.clone(),
		event_row.clone(),
	);

	Ok(DispatchFrame {
		namespace: plan.namespace.name().to_string(),
		event: sumtype.name,
		variant: plan.variant_name.clone(),
		variant_ref,
		procedures,
		next_handler: 0,
		handler: None,
		event_fields,
		event_layout,
		event_row,
		previous: Arc::clone(previous),
		dispatch_depth,
	})
}

fn qualified_name(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	procedure: &Procedure,
) -> Result<String, ValueError> {
	let namespace = services.catalog.get_namespace(&mut tx.reborrow(), procedure.namespace())?;
	Ok(format!("{}::{}", namespace.name(), procedure.name()))
}

impl DispatchFrame {
	fn compile_handler(
		&self,
		services: &Arc<Services>,
		symbols: &SymbolTable,
		tx: &mut Transaction<'_>,
		procedure: &Procedure,
		handler_name: &str,
	) -> Result<Arc<Vec<Compiled>>, ValueError> {
		let session = tx.context().identity.session;
		enforce_call_policy(
			services,
			symbols,
			tx,
			session,
			handler_name,
			CallSite::EventHandler {
				event: &self.event,
				variant: &self.variant,
			},
		)?;

		let compiled = services.compiler.compile_exact(
			tx,
			procedure.body().unwrap_or_default(),
			inject_from_policies,
		)?;

		match compiled {
			CompilationResult::Ready(compiled_list) => Ok(compiled_list),
			CompilationResult::Incremental(_) => {
				Err(internal_error!("Handler body requires more input during dispatch"))
			}
		}
	}

	fn invocation(&self, handler: &RunningHandler, outcome: &str, message: String) -> CapturedInvocation {
		CapturedInvocation {
			sequence: 0,
			namespace: self.namespace.clone(),
			handler: handler.name.clone(),
			event: self.event.clone(),
			variant: self.variant.clone(),
			duration: Duration::from_std(handler.start.elapsed()),
			outcome: outcome.to_string(),
			message,
		}
	}

	fn finish_handler(&mut self, tx: &mut Transaction<'_>) {
		if let Some(handler) = self.handler.take() {
			tx.record_test_handler(self.invocation(&handler, "success", String::new()));
		}
	}

	pub(crate) fn record_failure(&self, tx: &mut Transaction<'_>, error: &ValueError) {
		if let Some(handler) = &self.handler {
			tx.record_test_handler(self.invocation(handler, "error", format!("{}", error)));
		}
	}

	fn fire_native_handlers(
		&self,
		services: &Arc<Services>,
		symbols: &SymbolTable,
		tx: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<usize, ValueError> {
		let native_handlers = services.get_handlers(tx, self.variant_ref);
		let native_count = native_handlers.len();
		if !native_handlers.is_empty() {
			let named_map: HashMap<String, Value> = self
				.event_layout
				.columns()
				.iter()
				.map(|column| column.name.clone())
				.zip(self.event_layout.values(&self.event_row))
				.collect();
			let call_params = Params::Named(Arc::new(named_map));

			for native_proc in native_handlers {
				let handler_fragment =
					Fragment::internal(format!("handler for {}::{}", self.event, self.variant));
				let handler_name = native_proc.info().name.clone();
				let _result = invoke_procedure_routine(
					services,
					symbols,
					tx,
					identity,
					ProcedureCall {
						routine: &native_proc,
						fragment: &handler_fragment,
						target: &handler_name,
						params: &call_params,
					},
					CallSite::EventHandler {
						event: &self.event,
						variant: &self.variant,
					},
				)?;
			}
		}
		Ok(native_count)
	}
}

impl Vm {
	pub(crate) fn advance_dispatch(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Resume, ValueError> {
		loop {
			let Some(CallFrame {
				body,
				kind: CallKind::Dispatch(dispatch),
				result,
				emitted,
				scope_depth,
				..
			}) = self.frames.last_mut()
			else {
				return Err(internal_error!("VM dispatch frame missing"));
			};
			if let Some(handler) = &mut dispatch.handler {
				let returned = !mem::replace(&mut self.control_flow, ControlFlow::Normal).is_normal();
				if !returned && let Some(next) = handler.units.get(handler.unit + 1) {
					handler.unit += 1;
					*body = Arc::clone(&next.instructions);
					self.ip = 0;
					return Ok(Resume::Running);
				}
				self.symbols.truncate_scopes(*scope_depth);
				self.emitted_scalar = None;
				result.clear();
				emitted.clear();
				dispatch.finish_handler(tx);
			}
			let Some(procedure) = dispatch.procedures.get(dispatch.next_handler) else {
				break;
			};
			let handler_name = qualified_name(services, tx, procedure)?;
			let units = dispatch.compile_handler(services, &self.symbols, tx, procedure, &handler_name)?;
			let name = procedure.name().to_string();
			dispatch.next_handler += 1;
			let start = services.runtime_context.clock.instant();
			self.symbols.enter_handler(Callee::Procedure {
				id: procedure.id(),
				name: Fragment::internal(handler_name),
			});
			populate_symbols(&mut self.symbols, Self::visible_params(&self.params, self.params_hidden))?;
			for (var_name, variable) in &dispatch.event_fields {
				self.symbols.set(var_name.clone(), variable.clone(), true)?;
			}
			*body = first_unit(&units);
			dispatch.handler = Some(RunningHandler {
				name,
				start,
				units,
				unit: 0,
			});
			self.ip = 0;
			return Ok(Resume::Running);
		}
		let Some(CallFrame {
			kind: CallKind::Dispatch(dispatch),
			..
		}) = self.frames.last()
		else {
			return Err(internal_error!("VM dispatch frame missing"));
		};
		let native_count = dispatch.fire_native_handlers(services, &self.symbols, tx, self.identity)?;
		let total_fired = dispatch.procedures.len() + native_count;
		let Ok(total_fired) = u8::try_from(total_fired) else {
			return Err(CatalogError::InvalidDefinition {
				kind: CatalogObjectKind::Event,
				name: dispatch.event.clone(),
				field: "handlers",
				reason: format!(
					"of variant `{}` must be at most 255, got {}",
					dispatch.variant, total_fired
				),
				fragment: Fragment::None,
			}
			.into());
		};
		let fired = result_rows(&["handlers_fired"], vec![vec![Value::Uint8(total_fired)]])?;
		let CallKind::Dispatch(dispatch) = self.pop_body_frame()? else {
			return Err(internal_error!("VM dispatch frame missing"));
		};
		tx.set_context(dispatch.previous);
		self.dispatch_depth = dispatch.dispatch_depth;
		self.stack.push(fired);
		Ok(self.resume_caller())
	}
}
