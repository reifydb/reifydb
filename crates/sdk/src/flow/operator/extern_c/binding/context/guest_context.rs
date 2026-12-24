// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{marker::PhantomData, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::OperatorState};
use reifydb_flow_async::operator::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	key::operator::state::{KeyspaceId, group::GroupId},
	state::operator_queue::OperatorQueueEntry,
};

use crate::{
	error::SdkError,
	flow::operator::{
		context::{ClassBatch, ClassState, CustomClass, GuestContext, WindowClass},
		extern_c::binding::{
			context::{ClassFramedState, ExternCClassState, ExternCContext},
			state::operator_queue::{
				operator_queue_first, operator_queue_peek, operator_queue_pop, operator_queue_push,
				operator_queue_remove,
			},
		},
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
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		operator_queue_push(self, queue, &rows)
	}
	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		operator_queue_pop(self, queue, from, through, limit)
	}
	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		operator_queue_first(self, queue, from)
	}
	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError>
	where
		C: WindowClass,
	{
		operator_queue_peek(self, queue, from, limit)
	}
	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError>
	where
		C: WindowClass,
	{
		operator_queue_remove(self, queue, keys)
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
