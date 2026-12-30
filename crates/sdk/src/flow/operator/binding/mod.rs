// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod context;
pub mod state;

use std::num::NonZeroUsize;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{
	flow::parameter::DeclaredParameter,
	interface::{catalog::flow::OperatorId, change::Change},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
};
use reifydb_value::config::ExtensionParams;

use crate::{
	error::SdkError,
	flow::{
		operator::{
			MountedOperator, OperatorMetadata,
			binding::context::PortContext,
			column::operator::{DictionaryOf, OperatorColumn},
			context::{ClassValue, check::check_inputs},
			timer::Timer,
			view::in_process::InProcessChangeView,
		},
		port::{
			CallInfo, DiffDictionaries, GuestPort, HostPort, OperatorDescriptor, PortColumn,
			PortDictionaryOf,
		},
	},
};

pub struct OperatorGuest<M> {
	page: NonZeroUsize,
	input: Option<RowLayout>,
	created: Option<Created<M>>,
}

struct Created<M> {
	operator: OperatorId,
	logic: M,
}

impl<M> OperatorGuest<M> {
	pub fn new(page: NonZeroUsize) -> Self {
		Self {
			page,
			input: None,
			created: None,
		}
	}
}

impl<M: OperatorMetadata> OperatorGuest<M> {
	fn created<'a>(created: &'a mut Option<Created<M>>, call: &str) -> Result<(OperatorId, &'a mut M), SdkError> {
		match created {
			Some(created) => Ok((created.operator, &mut created.logic)),
			None => Err(SdkError::Other(format!("{} was called for {call} before create", M::NAME))),
		}
	}
}

fn port_dictionary_of(dictionary_of: DictionaryOf) -> PortDictionaryOf {
	match dictionary_of {
		DictionaryOf::Column(column) => PortDictionaryOf {
			parameter: None,
			column: Some(column.to_string()),
		},
		DictionaryOf::Parameter {
			name,
			default,
		} => PortDictionaryOf {
			parameter: Some(name.to_string()),
			column: default.map(str::to_string),
		},
	}
}

fn port_columns(columns: &[OperatorColumn]) -> Vec<PortColumn> {
	columns.iter()
		.map(|column| PortColumn {
			name: column.name.to_string(),
			type_constraint: column.type_constraint.clone(),
			description: column.description.to_string(),
			dictionary_of: column.dictionary_of.map(port_dictionary_of),
		})
		.collect()
}

impl<M> GuestPort for OperatorGuest<M>
where
	M: MountedOperator + OperatorMetadata,
{
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(OperatorDescriptor {
			name: M::NAME.to_string(),
			version: M::VERSION.to_string(),
			description: M::DESCRIPTION.to_string(),
			parameters: M::PARAMETERS.iter().map(DeclaredParameter::from).collect(),
			input: port_columns(M::INPUT_COLUMNS),
			output: port_columns(M::OUTPUT_COLUMNS),
			capabilities: M::CAPABILITIES.to_vec(),
			class: M::Class::CLASS,
			window: M::WINDOW,
		})
	}

	fn create(&mut self, operator: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<(), SdkError> {
		if let Some(created) = &self.created {
			return Err(SdkError::Other(format!(
				"{} already runs as operator {}, it cannot be created again as operator {}",
				M::NAME,
				created.operator.0,
				operator.0
			)));
		}
		self.created = Some(Created {
			operator,
			logic: M::create(
				operator,
				&params.declaring(M::PARAMETERS.iter().map(|parameter| parameter.name)),
				with,
			)?,
		});
		Ok(())
	}

	fn bind(&mut self, input: &RowLayout) -> Result<(), SdkError> {
		check_inputs(M::NAME, M::INPUT_COLUMNS, input)?;
		self.input = Some(input.clone());
		Ok(())
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		info: CallInfo,
		change: &Change,
		dictionaries: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		let (operator, logic) = Self::created(&mut self.created, "apply")?;
		let empty = RowLayout::empty();
		let layout = match &self.input {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => {
				return Err(SdkError::Other(format!(
					"mounted operator {} has no input layout",
					operator.0
				)));
			}
		};
		let view = InProcessChangeView::resolved(change, layout, dictionaries)?;
		let mut ctx = PortContext::of::<M>(host, operator, info, self.page);
		logic.apply(&mut ctx, view)?;
		ctx.finish()
	}

	fn on_timer(&mut self, host: &mut impl HostPort, info: CallInfo, timer: Timer<'_>) -> Result<(), SdkError> {
		let (operator, logic) = Self::created(&mut self.created, "on_timer")?;
		let mut ctx = PortContext::of::<M>(host, operator, info, self.page);
		logic.on_timer(&mut ctx, timer)?;
		ctx.finish()
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		let (_, logic) = Self::created(&mut self.created, "sample")?;
		Ok(logic.sample())
	}
}

#[cfg(test)]
mod tests;
