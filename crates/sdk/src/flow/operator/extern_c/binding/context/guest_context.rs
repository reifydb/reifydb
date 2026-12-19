// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_codec::row::operator::state::OperatorState;
use reifydb_core::key::operator::state::group::GroupId;
use reifydb_flow_async::operator::state::forget_pass_outcome::ForgetPassOutcome;

use crate::{
	error::SdkError,
	flow::operator::{
		context::{ClassBatch, ClassState, CustomClass, GuestContext, WindowClass},
		extern_c::binding::context::{ClassFramedState, ExternCClassState, ExternCContext},
	},
};

impl<C> GuestContext<C> for ExternCContext {
	type State<'s>
		= ExternCClassState<'s, C>
	where
		C: CustomClass;
	type WindowState<'s> = ClassFramedState<'s>;

	fn state(&mut self) -> ExternCClassState<'_, C>
	where
		C: CustomClass,
	{
		ExternCClassState {
			state: ClassFramedState {
				state: ExternCContext::state(self),
				class: C::CLASS,
			},
			_class: PhantomData,
		}
	}
	fn window_state(&mut self) -> ClassFramedState<'_>
	where
		C: WindowClass,
	{
		ClassFramedState {
			state: ExternCContext::state(self),
			class: C::CLASS,
		}
	}
	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError>
	where
		C: WindowClass,
	{
		ExternCContext::forget_group_identities(self, groups, limit)
	}
	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		Err(SdkError::NotImplemented(format!(
			"an extern-c guest cannot forget {} groups at flush; its host never offers it",
			groups.len()
		)))
	}
}

impl<C> ClassState<C> for ExternCClassState<'_, C>
where
	C: CustomClass,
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
