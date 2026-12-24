// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	key::operator::state::{KeyspaceId, group::GroupId},
	state::operator_queue::OperatorQueueEntry,
};

use crate::{
	error::SdkError,
	flow::operator::{
		context::{CustomClass, GuestContext, WindowClass, classed::ClassedState},
		extern_c::binding::{
			context::{ClassFramedState, ExternCContext},
			state::operator_queue::{
				operator_queue_first, operator_queue_peek, operator_queue_pop, operator_queue_push,
				operator_queue_remove,
			},
		},
	},
};

impl<C> GuestContext<C> for ExternCContext {
	type State<'s>
		= ClassedState<ClassFramedState<'s>, C>
	where
		C: CustomClass;
	type WindowState<'s> = ClassFramedState<'s>;

	fn state(&mut self) -> ClassedState<ClassFramedState<'_>, C>
	where
		C: CustomClass,
	{
		ClassedState::new(ClassFramedState {
			state: ExternCContext::state(self),
			class: C::CLASS,
		})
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
