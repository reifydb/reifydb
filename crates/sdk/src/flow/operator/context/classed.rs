// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_codec::row::operator::state::OperatorState;

use crate::{
	error::SdkError,
	flow::operator::context::{ClassBatch, ClassState, CustomClass, GuestState},
};

pub struct ClassedState<S, C> {
	state: S,
	_class: PhantomData<fn() -> C>,
}

impl<S, C> ClassedState<S, C> {
	pub(crate) fn new(state: S) -> Self {
		Self {
			state,
			_class: PhantomData,
		}
	}
}

impl<C, S> ClassState<C> for ClassedState<S, C>
where
	C: CustomClass,
	S: GuestState,
{
	fn get<T>(&self, keys: &[C::Key]) -> Result<Vec<Option<T>>, SdkError>
	where
		T: OperatorState,
	{
		ClassState::<C>::get(&self.state, keys)
	}
	fn set<T>(&mut self, rows: &[(C::Key, T)]) -> Result<(), SdkError>
	where
		T: OperatorState,
	{
		ClassState::<C>::set(&mut self.state, rows)
	}
	fn remove(&mut self, keys: &[C::Key]) -> Result<(), SdkError> {
		ClassState::<C>::remove(&mut self.state, keys)
	}
	fn contains(&self, keys: &[C::Key]) -> Result<Vec<bool>, SdkError> {
		ClassState::<C>::contains(&self.state, keys)
	}
	fn batch<T>(&mut self, keys: &[C::Key]) -> Result<ClassBatch<C, T>, SdkError>
	where
		T: OperatorState,
	{
		ClassState::<C>::batch(&mut self.state, keys)
	}
	fn write_batch<T>(&mut self, batch: ClassBatch<C, T>) -> Result<(), SdkError>
	where
		T: OperatorState,
	{
		ClassState::<C>::write_batch(&mut self.state, batch)
	}
}
