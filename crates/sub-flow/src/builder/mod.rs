// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;
#[cfg(reifydb_target = "host")]
use std::{any::type_name, fmt::Debug, sync::Arc};

#[cfg(reifydb_target = "host")]
use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
#[cfg(reifydb_target = "host")]
use reifydb_flow_host::operator::PortOperator;
#[cfg(reifydb_target = "host")]
use reifydb_model::metrics::heap::HeapSize;
#[cfg(reifydb_target = "host")]
use reifydb_sdk::flow::{
	operator::{
		ManagedMount, ManagedOperator, MountedOperator, NostateMount, NostateOperator, OperatorMetadata,
		UnmanagedMount, UnmanagedOperator,
		column::row::{OutputRows, Row},
		context::Windowed,
		kind::{Mounted, OperatorKind},
		mount::mount,
		windowed::{
			operator::{CarryEmit, Emit, RollingKinds, WindowedOperator},
			row::{Carry, RowDriver},
			top_k::TopKDriver,
		},
	},
	port::{
		GuestPort,
		shim::{Shim, in_process::InProcess},
	},
};

use crate::operator::registry::CustomOperators;
#[cfg(reifydb_target = "host")]
use crate::operator::registry::{CustomOperatorEntry, OperatorFactory, OperatorSource};

#[cfg(reifydb_target = "host")]
type TopKey<T> = <<T as WindowedOperator>::Output as OutputRows>::Key;

#[cfg(reifydb_target = "host")]
type TopRow<T> = <<T as WindowedOperator>::Output as OutputRows>::Row;

pub struct FlowConfigurator {
	operators_dir: Option<PathBuf>,
	custom_operators: CustomOperators,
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
			custom_operators: CustomOperators::default(),
		}
	}

	pub fn operators_dir(mut self, path: PathBuf) -> Self {
		self.operators_dir = Some(path);
		self
	}

	#[cfg(reifydb_target = "host")]
	pub fn register_operator<T>(mut self) -> Self
	where
		T: OperatorKind,
	{
		self.register_native::<Mounted<T>>(Arc::new(|operator, params, with| {
			let guest = InProcess.guest::<Mounted<T>>();
			Ok(Box::new(PortOperator::create(guest, operator, params, with)?))
		}));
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
		self.register_native::<M>(Arc::new(|operator, params, with| {
			let logic = M::create(operator, params, with)?;
			Ok(mount(logic, operator, M::CAPABILITIES))
		}));
		self
	}

	#[cfg(reifydb_target = "host")]
	fn register_native<M>(&mut self, factory: OperatorFactory)
	where
		M: MountedOperator + OperatorMetadata + 'static,
	{
		let descriptor = InProcess.guest::<M>().describe().unwrap_or_else(|error| {
			panic!("native operator {} cannot describe itself: {error}", type_name::<M>())
		});
		self.custom_operators.register(CustomOperatorEntry {
			descriptor,
			source: OperatorSource::Native(type_name::<M>()),
			factory,
		});
	}

	pub(crate) fn configure(self) -> FlowConfig {
		FlowConfig {
			operators_dir: self.operators_dir,
			custom_operators: self.custom_operators,
		}
	}
}

pub struct FlowConfig {
	pub operators_dir: Option<PathBuf>,

	pub custom_operators: CustomOperators,
}

#[cfg(test)]
mod tests;
