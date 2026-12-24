// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
use std::fmt::Debug;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

#[cfg(reifydb_target = "host")]
use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_core::event::operator::OperatorColumn;
use reifydb_flow_async::operator::BoxedHostOperator;
use reifydb_model::{
	common::{OperatorClass, WindowRequirements},
	interface::catalog::flow::OperatorId,
	operator_with::ApplyWith,
};
#[cfg(reifydb_target = "host")]
use reifydb_model::{interface::flow::to_bitmask, metrics::heap::HeapSize};
#[cfg(reifydb_target = "host")]
use reifydb_sdk::flow::operator::mount::mount;
#[cfg(reifydb_target = "host")]
use reifydb_sdk::flow::operator::{
	ManagedMount, ManagedOperator, MountedOperator, NostateMount, NostateOperator, UnmanagedMount,
	UnmanagedOperator,
	column::row::{OutputRows, Row},
	context::{ClassValue, Windowed},
	windowed::{
		operator::{CarryEmit, Emit, RollingKinds, WindowedOperator},
		row::{Carry, RowDriver},
		top_k::TopKDriver,
	},
};
#[cfg(reifydb_target = "host")]
use reifydb_sdk::flow::operator::{OperatorMetadata, column::operator::OperatorColumn as SdkOperatorColumn};
use reifydb_value::{config::ExtensionParams, error::ValueError};

#[cfg(reifydb_target = "host")]
type TopKey<T> = <<T as WindowedOperator>::Output as OutputRows>::Key;

#[cfg(reifydb_target = "host")]
type TopRow<T> = <<T as WindowedOperator>::Output as OutputRows>::Row;

pub(crate) type OperatorFactory =
	Arc<dyn Fn(OperatorId, &ExtensionParams, &ApplyWith) -> Result<BoxedHostOperator, ValueError> + Send + Sync>;

#[derive(Clone)]
pub struct CustomOperatorEntry {
	pub factory: OperatorFactory,
	pub abi: Option<u32>,
	pub version: String,
	pub description: String,
	pub capabilities: u32,
	pub input: Vec<OperatorColumn>,
	pub output: Vec<OperatorColumn>,
	pub class: OperatorClass,
	pub window: WindowRequirements,
}

#[derive(Clone, Default)]
pub struct CustomOperators {
	inner: Arc<HashMap<String, CustomOperatorEntry>>,
}

impl CustomOperators {
	pub(crate) fn new(map: HashMap<String, CustomOperatorEntry>) -> Self {
		Self {
			inner: Arc::new(map),
		}
	}

	pub(crate) fn get(&self, name: &str) -> Option<&OperatorFactory> {
		self.inner.get(name).map(|entry| &entry.factory)
	}

	pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &CustomOperatorEntry)> {
		self.inner.iter()
	}
}

#[cfg(reifydb_target = "host")]
fn describe_columns(columns: &[SdkOperatorColumn]) -> Vec<OperatorColumn> {
	columns.iter()
		.map(|column| OperatorColumn {
			name: column.name.to_string(),
			field_type: column.type_constraint.clone(),
			description: column.description.to_string(),
		})
		.collect()
}

pub struct FlowConfigurator {
	operators_dir: Option<PathBuf>,
	custom_operators: HashMap<String, CustomOperatorEntry>,
}

impl Default for FlowConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl FlowConfigurator {
	pub fn new() -> Self {
		Self {
			operators_dir: None,
			custom_operators: HashMap::new(),
		}
	}

	pub fn operators_dir(mut self, path: PathBuf) -> Self {
		self.operators_dir = Some(path);
		self
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_managed_operator<T>(self) -> Self
	where
		T: ManagedOperator + 'static,
	{
		self.register_mounted::<ManagedMount<T>>()
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_unmanaged_operator<T>(self) -> Self
	where
		T: UnmanagedOperator + 'static,
	{
		self.register_mounted::<UnmanagedMount<T>>()
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_nostate_operator<T>(self) -> Self
	where
		T: NostateOperator + 'static,
	{
		self.register_mounted::<NostateMount<T>>()
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_windowed_operator<T>(self) -> Self
	where
		T: Emit + 'static,
		T::Output: Row,
		for<'a> &'a T::GroupKey: IntoEncodedKey,
		RowDriver<T>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
	{
		self.register_mounted::<RowDriver<T>>()
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_carry_operator<T>(self) -> Self
	where
		T: CarryEmit + 'static,
		T::Output: Row + Clone + Debug + StateCodec + HeapSize,
		for<'a> &'a T::GroupKey: IntoEncodedKey,
		RowDriver<T, Carry>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
	{
		self.register_mounted::<RowDriver<T, Carry>>()
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_top_k_operator<T>(self) -> Self
	where
		T: Emit + 'static,
		T::Kinds: RollingKinds,
		T::Output: OutputRows + IntoIterator<Item = (TopKey<T>, TopRow<T>)>,
		for<'a> &'a T::GroupKey: IntoEncodedKey,
		for<'a> &'a TopKey<T>: IntoEncodedKey,
		TopKDriver<T>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
	{
		self.register_mounted::<TopKDriver<T>>()
	}

	#[cfg(reifydb_target = "host")]
	fn register_mounted<M>(mut self) -> Self
	where
		M: MountedOperator + OperatorMetadata + 'static,
	{
		self.custom_operators.insert(
			M::NAME.to_string(),
			CustomOperatorEntry {
				factory: Arc::new(|operator, params, with| {
					let logic = M::create(operator, params, with)?;
					Ok(mount(logic, operator, M::CAPABILITIES))
				}),
				abi: None,
				version: <M as OperatorMetadata>::VERSION.to_string(),
				description: <M as OperatorMetadata>::DESCRIPTION.to_string(),
				capabilities: to_bitmask(<M as OperatorMetadata>::CAPABILITIES),
				input: describe_columns(<M as OperatorMetadata>::INPUT_COLUMNS),
				output: describe_columns(<M as OperatorMetadata>::OUTPUT_COLUMNS),
				class: <M::Class as ClassValue>::CLASS,
				window: <M as MountedOperator>::WINDOW,
			},
		);
		self
	}

	pub(crate) fn configure(self) -> FlowConfig {
		FlowConfig {
			operators_dir: self.operators_dir,
			custom_operators: CustomOperators::new(self.custom_operators),
		}
	}
}

pub struct FlowConfig {
	pub operators_dir: Option<PathBuf>,

	pub custom_operators: CustomOperators,
}
