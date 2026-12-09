// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::{
	internal_error,
	testing::CapturedInvocation,
	value::batch::empty_batch,
};
use reifydb_codec::row::layout::RowLayout;
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::Variable,
	tree::row::{eval_constant, overlay_row},
};
use reifydb_policy::inject_from_policies;
use reifydb_rql::{compiler::CompilationResult, nodes::DispatchNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, duration::Duration, sumtype::VariantRef},
};

use crate::vm::{
	callable::{CallSite, ProcedureCall, enforce_call_policy, invoke_procedure_routine},
	instruction::{dml::dispatch_depth::DispatchDepth, result::result_rows},
	services::Services,
	vm::Vm,
};

pub(crate) fn dispatch(
	vm: &mut Vm,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: DispatchNode,
	params: &Params,
	dispatch_depth: u8,
) -> Result<Variable, ValueError> {
	let prev = tx.context().clone();
	tx.set_context(prev.with_current(vm.identity));
	let result = fire_handlers(vm, services, tx, plan, params, dispatch_depth);
	tx.set_context(prev);
	result
}

fn fire_handlers(
	vm: &mut Vm,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: DispatchNode,
	params: &Params,
	dispatch_depth: u8,
) -> Result<Variable, ValueError> {
	if dispatch_depth >= DispatchDepth::MAX.depth() {
		return Err(internal_error!(
			"Max dispatch depth ({}) exceeded for event variant '{}'",
			DispatchDepth::MAX.depth(),
			plan.variant_name
		));
	}

	let sumtype = {
		let mut tx_tmp = tx.reborrow();
		services.catalog.get_sumtype(&mut tx_tmp, plan.on_sumtype_id)?
	};

	let variant_name_lower = plan.variant_name.to_lowercase();
	let Some(variant) = sumtype.variants.iter().find(|v| v.name == variant_name_lower) else {
		return Err(internal_error!(
			"Variant '{}' not found in event type '{}'",
			plan.variant_name,
			sumtype.name
		));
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

	let handler_count = procedures.len();

	let statement = tx.context().statement;
	let base = EvalContext {
		params,
		symbols: &vm.symbols,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement: &statement,
		identity: tx.identity(),
		batch: empty_batch(),
		row_count: 1,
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

	for procedure in &procedures {
		let handler_namespace = {
			let mut tx_tmp = tx.reborrow();
			services.catalog.get_namespace(&mut tx_tmp, procedure.namespace())?.name().to_string()
		};
		let handler_name = format!("{}::{}", handler_namespace, procedure.name());
		let session = tx.context().identity.session;
		enforce_call_policy(
			services,
			&vm.symbols,
			tx,
			session,
			&handler_name,
			CallSite::EventHandler {
				event: &sumtype.name,
				variant: &plan.variant_name,
			},
		)?;

		let compiled = services.compiler.compile_with_policy(
			tx,
			procedure.body().unwrap_or_default(),
			inject_from_policies,
		)?;

		match compiled {
			CompilationResult::Ready(compiled_list) => {
				let handler_start = services.runtime_context.clock.instant();
				let saved_ip = vm.ip;

				vm.symbols.enter_scope();
				for (var_name, variable) in &event_fields {
					vm.symbols.set(var_name.clone(), variable.clone(), true)?;
				}

				let mut handler_result = Vec::new();
				let outer_emit = vm.emitted_scalar.take();
				for compiled_unit in compiled_list.iter() {
					vm.ip = 0;
					if let Err(e) =
						vm.run(services, tx, &compiled_unit.instructions, &mut handler_result)
					{
						tx.record_test_handler(CapturedInvocation {
							sequence: 0,
							namespace: plan.namespace.name().to_string(),
							handler: procedure.name().to_string(),
							event: sumtype.name.clone(),
							variant: plan.variant_name.clone(),
							duration: Duration::from_std(handler_start.elapsed()),
							outcome: "error".to_string(),
							message: format!("{}", e),
						});
						return Err(e);
					}
				}

				vm.ip = saved_ip;
				vm.emitted_scalar = outer_emit;
				let _ = vm.symbols.exit_scope();

				tx.record_test_handler(CapturedInvocation {
					sequence: 0,
					namespace: plan.namespace.name().to_string(),
					handler: procedure.name().to_string(),
					event: sumtype.name.clone(),
					variant: plan.variant_name.clone(),
					duration: Duration::from_std(handler_start.elapsed()),
					outcome: "success".to_string(),
					message: String::new(),
				});
			}
			CompilationResult::Incremental(_) => {
				return Err(internal_error!("Handler body requires more input during dispatch"));
			}
		}
	}

	let native_handlers = services.get_handlers(tx, variant_ref);
	let native_count = native_handlers.len();
	if !native_handlers.is_empty() {
		let named_map: HashMap<String, Value> = event_layout
			.columns()
			.iter()
			.map(|column| column.name.clone())
			.zip(event_layout.values(&event_row))
			.collect();
		let call_params = Params::Named(Arc::new(named_map));

		for native_proc in native_handlers {
			let handler_fragment =
				Fragment::internal(format!("handler for {}::{}", sumtype.name, plan.variant_name));
			let handler_name = native_proc.info().name.clone();
			let _result = invoke_procedure_routine(
				services,
				&vm.symbols,
				tx,
				vm.identity,
				ProcedureCall {
					routine: &native_proc,
					fragment: &handler_fragment,
					target: &handler_name,
					params: &call_params,
				},
				CallSite::EventHandler {
					event: &sumtype.name,
					variant: &plan.variant_name,
				},
			)?;
		}
	}

	let total_fired = handler_count + native_count;
	result_rows(&["handlers_fired"], vec![vec![Value::Uint8(total_fired as u8)]])
}
