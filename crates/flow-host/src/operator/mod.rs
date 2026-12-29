// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	backtrace::Backtrace,
	cell::RefCell,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::sink::dictionaries::OmittedDictionary;
use reifydb_flow_async::operator::{
	HostOperator, OperatorOutput, TargetedDiffs, apply::declared_layout, host::HostContext,
};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	internal_err,
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
};
use reifydb_runtime::fatal::{
	describe_payload, fatal, is_armed,
	report::{FatalKind, FatalReport},
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{timer::Timer as GuestTimer, view::in_process::InProcessChangeView},
		port::{CallInfo, GuestPort, OperatorDescriptor},
	},
};
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::{dictionary::diff_dictionaries, dispatcher::HostDispatcher, emit::EmitCheck};

pub struct PortOperator<G> {
	guest: RefCell<G>,
	operator: OperatorId,
	descriptor: OperatorDescriptor,
	dictionaries: OutputDictionaries,
	input: Option<RowLayout>,
	output: EmitCheck,
}

struct OutputDictionaries {
	named: Vec<(String, String)>,
	omitted: Vec<OmittedDictionary>,
}

impl OutputDictionaries {
	fn resolve(descriptor: &OperatorDescriptor, params: &ExtensionParams) -> Result<Self, ValueError> {
		let mut named = Vec::new();
		let mut omitted = Vec::new();
		for output in &descriptor.output {
			let Some(dictionary_of) = &output.dictionary_of else {
				continue;
			};
			let given = match &dictionary_of.parameter {
				Some(parameter) => params.str(parameter)?,
				None => None,
			};
			match (given.or_else(|| dictionary_of.column.clone()), &dictionary_of.parameter) {
				(Some(input), _) => named.push((output.name.clone(), input)),
				(None, Some(parameter)) => omitted.push(OmittedDictionary {
					operator: descriptor.name.clone(),
					column: output.name.clone(),
					parameter: parameter.clone(),
				}),
				(None, None) => {
					return internal_err!(
						"output column {} of {} takes its dictionary from neither a column nor a parameter",
						output.name,
						descriptor.name
					);
				}
			}
		}
		Ok(Self {
			named,
			omitted,
		})
	}
}

impl<G: GuestPort> PortOperator<G> {
	pub fn create(
		mut guest: G,
		operator: OperatorId,
		params: &ExtensionParams,
		with: &ApplyWith,
	) -> Result<Self, ValueError> {
		let descriptor = guest.describe()?;
		guest.create(operator, params, with)?;
		let dictionaries = OutputDictionaries::resolve(&descriptor, params)?;
		Ok(Self {
			guest: RefCell::new(guest),
			operator,
			output: EmitCheck::declared(&descriptor.name, &descriptor.output),
			descriptor,
			dictionaries,
			input: None,
		})
	}

	fn check_inputs(&self, layout: &RowLayout) -> Result<(), SdkError> {
		for column in &self.descriptor.input {
			let arrives_optional = layout
				.columns()
				.iter()
				.any(|arriving| arriving.name == column.name && arriving.field_type.optional);
			if arrives_optional && !column.type_constraint.is_optional() {
				return Err(SdkError::DeclarationMismatch(format!(
					"{} receives {} with optional true but declares {} with optional false",
					self.descriptor.name, column.name, column.name
				)));
			}
		}
		Ok(())
	}

	fn call(
		&mut self,
		host: &mut dyn HostContext,
		stage: &'static str,
		change: Option<&Change>,
		call: impl FnOnce(&mut G, &mut HostDispatcher<'_>, CallInfo) -> Result<(), SdkError>,
	) -> Result<TargetedDiffs, ValueError> {
		let place = host.batch_place();
		let info = CallInfo {
			batch_time: host.batch_time(),
			forgets_groups: host.state_forgets_groups(),
			continues: place.continues,
			more: place.more,
		};
		let mut dispatcher = HostDispatcher::new(host, self.operator, self.descriptor.class, &self.output);
		let guest = self.guest.get_mut();
		match catch(self.operator, stage, || call(guest, &mut dispatcher, info)) {
			Ok(()) => dispatcher.finish(),
			Err(error) if dispatcher.failure().is_none() && error.is_declaration_mismatch() => {
				Err(error.into())
			}
			Err(error) => {
				if let (None, Some(change), Some(layout)) =
					(dispatcher.failure(), change, self.input.as_ref())
				{
					InProcessChangeView::new(change, layout, &[])?;
				}
				abort(self.operator, stage, &error, dispatcher.failure())
			}
		}
	}
}

fn report(kind: FatalKind, reason: String, operator: OperatorId, stage: &'static str) -> FatalReport {
	FatalReport::new(kind, reason)
		.component("flow operator")
		.with("operator", operator.0.to_string())
		.with("stage", stage)
		.backtrace(Backtrace::force_capture().to_string())
}

fn catch<R>(
	operator: OperatorId,
	stage: &'static str,
	call: impl FnOnce() -> Result<R, SdkError>,
) -> Result<R, SdkError> {
	match catch_unwind(AssertUnwindSafe(call)) {
		Ok(answer) => answer,
		Err(payload) if !is_armed() => resume_unwind(payload),
		Err(payload) => fatal(report(FatalKind::Panic, describe_payload(&payload), operator, stage)),
	}
}

fn abort(operator: OperatorId, stage: &'static str, error: &SdkError, host_failure: Option<&ValueError>) -> ! {
	let reason = format!("guest operator returned an error: {error:?}");
	let report = report(FatalKind::Error, reason, operator, stage);
	fatal(match host_failure {
		Some(failure) => report.with("host error", failure.to_string()),
		None => report,
	})
}

impl<G: GuestPort + Send> HostOperator for PortOperator<G> {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		&self.descriptor.capabilities
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		declared_layout(
			self.descriptor.output.iter().map(|column| (column.name.as_str(), &column.type_constraint)),
		)
	}

	fn output_dictionaries(&self) -> Vec<(String, String)> {
		self.dictionaries.named.clone()
	}

	fn omitted_dictionaries(&self) -> Vec<OmittedDictionary> {
		self.dictionaries.omitted.clone()
	}

	fn bind_layouts(&mut self, input: Option<RowLayout>, output: Option<RowLayout>) -> Result<(), ValueError> {
		if let Some(layout) = input.as_ref() {
			self.check_inputs(layout)?;
			self.guest.get_mut().bind(layout)?;
		}
		self.input = input;
		if let Some(layout) = output.as_ref() {
			self.output.bind(layout);
		}
		Ok(())
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let dictionaries = match self.input.as_ref() {
			Some(layout) => diff_dictionaries(host, &self.descriptor.input, layout, &change)?,
			None if change.diffs.is_empty() => Vec::new(),
			None => return internal_err!("mounted operator {} has no input layout", self.operator.0),
		};
		let diffs = self.call(host, "apply", Some(&change), |guest, host, info| {
			guest.apply(host, info, &change, &dictionaries)
		})?;
		Ok(OperatorOutput::targeted(diffs, change.changed_at))
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<OperatorOutput>, ValueError> {
		let due = timer.due;
		let diffs = self.call(host, "on_timer", None, |guest, host, info| {
			let timer = GuestTimer {
				due,
				kind: timer.kind,
				key: timer.key.as_ref(),
			};
			guest.on_timer(host, info, timer)
		})?;
		Ok((!diffs.is_empty()).then(|| OperatorOutput::targeted(diffs, due)))
	}

	fn sample(&self) -> Option<OperatorSample> {
		let mut guest = self.guest.borrow_mut();
		match catch(self.operator, "sample", || guest.sample()) {
			Ok(sample) => sample,
			Err(error) => abort(self.operator, "sample", &error, None),
		}
	}
}

#[cfg(test)]
mod tests;
