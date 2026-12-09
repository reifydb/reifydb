// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	fmt::{self, Display, Formatter},
	marker::PhantomData,
	mem,
	ops::Range,
	sync::Arc,
};

use reifydb_codec::row::shape::RowShape;
use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{dictionary::Dictionary, flow::OperatorId},
	operator_with::ApplyWith,
};
use reifydb_value::value::Value;

pub mod accumulator_oracle;
pub mod bridge;
pub mod context;
pub mod materialize;
pub mod runner;
pub mod schema;
pub mod strategy;

use bridge::OracleFn;
use context::ChaosContext;
use reifydb_sdk::flow::operator::{MountedOperator, OperatorMetadata};
use reifydb_testing_chaos::operator::{
	compare::Tolerances,
	event::ChaosBatch,
	scenario::{Scenario, SupportedOps},
	view::MaterializedView,
};
use runner::RunnableChaos;
use schema::{ChaosSchema, KeyStrategy};
use strategy::{ColumnRegistry, ColumnSampler, RowContent, samplers};

use crate::{builders::row_layout, in_process::harness::InProcessOperatorHarness};

const STEPS_DEFAULT: u32 = 200;

#[derive(Debug)]
pub enum ChaosError {
	UnreachableSupportedOps,

	MissingField(&'static str),

	OutputKeyColumnMissing(String),

	InputColumnsMissingSampler(Vec<String>),

	HarnessBuild(String),
}

impl Display for ChaosError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ChaosError::UnreachableSupportedOps => write!(
				f,
				"SupportedOps configuration is unreachable: enabling Update or Remove without Insert leaves the driver with no way to populate live rows"
			),
			ChaosError::MissingField(name) => write!(f, "missing required builder field: {name}"),
			ChaosError::OutputKeyColumnMissing(col) => {
				write!(f, "output_key column '{col}' is not present in output_shape")
			}
			ChaosError::InputColumnsMissingSampler(cols) => {
				write!(f, "input columns without samplers: {cols:?}")
			}
			ChaosError::HarnessBuild(msg) => write!(f, "operator harness build failed: {msg}"),
		}
	}
}

impl Error for ChaosError {}

pub struct ChaosHarness<C: MountedOperator + OperatorMetadata + 'static> {
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> ChaosHarness<C> {
	pub fn builder() -> ChaosHarnessBuilder<C> {
		ChaosHarnessBuilder::new()
	}
}

pub struct ChaosHarnessBuilder<C: MountedOperator + OperatorMetadata + 'static> {
	seed: u64,
	scenario: Scenario,
	supported_ops: SupportedOps,
	operator_id: OperatorId,
	version: CommitVersion,
	operator_params: Vec<(String, Value)>,
	operator_with: ApplyWith,
	dictionaries: Vec<(Dictionary, Vec<Value>)>,
	input_shape: Option<RowShape>,
	output_shape: Option<RowShape>,
	key_strategy: Option<KeyStrategy>,
	output_key_columns: Vec<String>,
	time_column: Option<String>,
	registry: ColumnRegistry,
	tolerances: Tolerances,
	oracle: Option<OracleFn>,
	_phantom: PhantomData<C>,
}

impl<C: MountedOperator + OperatorMetadata + 'static> Default for ChaosHarnessBuilder<C> {
	fn default() -> Self {
		Self::new()
	}
}

impl<C: MountedOperator + OperatorMetadata + 'static> ChaosHarnessBuilder<C> {
	pub fn new() -> Self {
		Self {
			seed: 0,
			scenario: Scenario::mixed(STEPS_DEFAULT),
			supported_ops: SupportedOps::default(),
			operator_id: OperatorId(1),
			version: CommitVersion(1),
			operator_params: Vec::new(),
			operator_with: ApplyWith::default(),
			dictionaries: Vec::new(),
			input_shape: None,
			output_shape: None,
			key_strategy: None,
			output_key_columns: Vec::new(),
			time_column: None,
			registry: ColumnRegistry::new(),
			tolerances: Tolerances::new(),
			oracle: None,
			_phantom: PhantomData,
		}
	}

	pub fn seed(mut self, seed: u64) -> Self {
		self.seed = seed;
		self
	}

	pub fn with_scenario(mut self, scenario: Scenario) -> Self {
		self.scenario = scenario;
		self
	}

	pub fn with_node_id(mut self, operator_id: OperatorId) -> Self {
		self.operator_id = operator_id;
		self
	}

	pub fn with_version(mut self, version: CommitVersion) -> Self {
		self.version = version;
		self
	}

	pub fn with_params<I, K>(mut self, params: I) -> Self
	where
		I: IntoIterator<Item = (K, Value)>,
		K: Into<String>,
	{
		self.operator_params = params.into_iter().map(|(k, v)| (k.into(), v)).collect();
		self
	}

	pub fn with(mut self, with: ApplyWith) -> Self {
		self.operator_with = with;
		self
	}

	pub fn with_dictionary(mut self, dictionary: Dictionary, values: Vec<Value>) -> Self {
		self.dictionaries.push((dictionary, values));
		self
	}

	pub fn with_input_shape(mut self, shape: RowShape) -> Self {
		self.input_shape = Some(shape);
		self
	}

	pub fn with_time_column(mut self, column: impl Into<String>) -> Self {
		self.time_column = Some(column.into());
		self
	}

	pub fn with_output_shape(mut self, shape: RowShape) -> Self {
		self.output_shape = Some(shape);
		self
	}

	pub fn with_key_strategy(mut self, key_strategy: KeyStrategy) -> Self {
		self.key_strategy = Some(key_strategy);
		self
	}

	pub fn with_output_key<I, S>(mut self, columns: I) -> Self
	where
		I: IntoIterator<Item = S>,
		S: Into<String>,
	{
		self.output_key_columns = columns.into_iter().map(Into::into).collect();
		self
	}

	pub fn with_column(mut self, name: impl Into<String>, sampler: ColumnSampler) -> Self {
		self.registry.register(name, sampler);
		self
	}

	pub fn with_row_constraints(mut self, f: impl Fn(&mut RowContent) + Send + Sync + 'static) -> Self {
		self.registry.set_constraint(Arc::new(f));
		self
	}

	pub fn with_tolerance(mut self, column: impl Into<String>, tol: f64) -> Self {
		self.tolerances = mem::take(&mut self.tolerances).with(column, tol);
		self
	}

	pub fn with_oracle<F>(mut self, f: F) -> Self
	where
		F: Fn(&ChaosContext, &[ChaosBatch]) -> MaterializedView + Send + Sync + 'static,
	{
		self.oracle = Some(Arc::new(f));
		self
	}

	pub fn build(self) -> Result<RunnableChaos<C>, ChaosError> {
		validate_supported_ops(&self.supported_ops)?;
		let input_shape = self.input_shape.ok_or(ChaosError::MissingField("input_shape"))?;
		let output_shape = self.output_shape.ok_or(ChaosError::MissingField("output_shape"))?;
		let key_strategy = self.key_strategy.ok_or(ChaosError::MissingField("key_strategy"))?;
		if self.output_key_columns.is_empty() {
			return Err(ChaosError::MissingField("output_key"));
		}
		let oracle = self.oracle.ok_or(ChaosError::MissingField("oracle"))?;

		let schema = ChaosSchema {
			input_shape,
			output_shape,
			key_strategy,
			output_key_columns: self.output_key_columns,
			time_column: self.time_column,
		};
		schema.validate().map_err(ChaosError::OutputKeyColumnMissing)?;
		self.registry.validate(&schema.input_shape).map_err(ChaosError::InputColumnsMissingSampler)?;
		let schema = Arc::new(schema);

		let mut context = ChaosContext::new(self.seed);
		context.dictionaries = self.dictionaries;

		let input_layout =
			row_layout(&schema.input_shape).map_err(|e| ChaosError::HarnessBuild(format!("{e:?}")))?;
		let mut builder = InProcessOperatorHarness::<C>::builder()
			.with_input_layout(input_layout)
			.with_node_id(self.operator_id)
			.with_version(self.version)
			.with_clock(context.clock.clone())
			.with(self.operator_with);
		for (k, v) in self.operator_params {
			builder = builder.add_param(k, v);
		}
		for (dictionary, values) in &context.dictionaries {
			builder = builder.with_dictionary(dictionary.clone(), values.clone());
		}
		let harness = builder.build().map_err(|e| ChaosError::HarnessBuild(format!("{e:?}")))?;

		Ok(RunnableChaos {
			context,
			scenario: self.scenario,
			schema,
			registry: Arc::new(self.registry),
			tolerances: self.tolerances,
			oracle,
			harness,
		})
	}
}

fn validate_supported_ops(ops: &SupportedOps) -> Result<(), ChaosError> {
	if ops.is_reachable() {
		Ok(())
	} else {
		Err(ChaosError::UnreachableSupportedOps)
	}
}

pub trait IntoColumnSampler {
	fn into_sampler(self) -> ColumnSampler;
}

impl IntoColumnSampler for ColumnSampler {
	fn into_sampler(self) -> ColumnSampler {
		self
	}
}

impl IntoColumnSampler for Range<u64> {
	fn into_sampler(self) -> ColumnSampler {
		samplers::u64_range(self)
	}
}

impl IntoColumnSampler for Range<u32> {
	fn into_sampler(self) -> ColumnSampler {
		samplers::u32_range(self)
	}
}

impl IntoColumnSampler for Range<i64> {
	fn into_sampler(self) -> ColumnSampler {
		samplers::i64_range(self)
	}
}

impl IntoColumnSampler for Range<f64> {
	fn into_sampler(self) -> ColumnSampler {
		samplers::f64_range(self)
	}
}

#[cfg(test)]
mod tests;
