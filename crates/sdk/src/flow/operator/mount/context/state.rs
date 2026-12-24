// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_model::{
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
	},
	state::{batch::StateBatch, timer::ScannedCell},
};

use crate::{
	error::SdkError,
	flow::operator::{
		context::{
			ClassBatch, ClassState, CustomClass, GuestBound, GuestState,
			check::{check_class_batch, class_framed, class_keyspace, guest_sweep_mask},
		},
		mount::context::{InProcessClassState, InProcessState, decode, encode, to_sdk_err},
	},
};

impl GuestState for InProcessState<'_> {
	fn get<T>(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<T>>, SdkError>
	where
		T: OperatorState,
	{
		for key in keys {
			class_framed(self.class, key)?;
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		let rows = unsafe { (*self.host).state_get(keys) }.map_err(to_sdk_err)?;
		rows.iter().map(|row| row.as_ref().map(decode).transpose()).collect()
	}
	fn set<T>(&mut self, rows: &[(GroupStateKey, T)]) -> Result<(), SdkError>
	where
		T: OperatorState,
	{
		let mut encoded = Vec::with_capacity(rows.len());
		for (key, value) in rows {
			encoded.push((key.clone(), encode(value)?));
		}
		self.set_bytes(encoded)
	}
	fn remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		self.remove_bytes(keys)
	}
	fn contains(&self, keys: &[GroupStateKey]) -> Result<Vec<bool>, SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		Ok(unsafe { (*self.host).state_get(keys) }.map_err(to_sdk_err)?.iter().map(Option::is_some).collect())
	}
	fn get_bytes(
		&self,
		keys: &[GroupStateKey],
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		let answers = unsafe { (*self.host).state_get(keys) }.map_err(to_sdk_err)?;
		for (key, row) in keys.iter().zip(answers) {
			if let Some(row) = row {
				visit(key.clone(), row)?;
			}
		}
		Ok(())
	}

	fn set_bytes(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		for (key, _) in &rows {
			class_framed(self.class, key)?;
		}
		if rows.is_empty() {
			return Ok(());
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).state_set(rows) }.map_err(to_sdk_err)
	}

	fn remove_bytes(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		for key in keys {
			class_framed(self.class, key)?;
		}
		if keys.is_empty() {
			return Ok(());
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).state_remove(keys) }.map_err(to_sdk_err)
	}

	fn batch_bytes(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		for key in &keys {
			class_framed(self.class, key)?;
		}
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).state_batch(keys) }.map_err(to_sdk_err)
	}

	fn write_batch_bytes(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		check_class_batch(self.class, &batch)?;
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).state_write_batch(batch) }.map_err(to_sdk_err)
	}

	fn range_bytes_visit(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		class_keyspace(self.class, keyspace)?;
		let range = GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.to_bound().map(<[u8]>::to_vec),
			end: end.to_bound().map(<[u8]>::to_vec),
		};
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively; the visitor
		// cannot reach the context, so it cannot re-enter the host while this borrow is live.
		unsafe { (*self.host).state_range_limited_visit(range, limit, &mut |k, row| Ok(visit(k, row)?)) }
			.map_err(to_sdk_err)
	}

	fn sweep_bytes(
		&self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		let sweep = unsafe { (*self.host).group_sweep(groups, limit, guest_sweep_mask(keyspaces)) }
			.map_err(to_sdk_err)?;
		Ok((sweep.rows, sweep.complete))
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError> {
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).take_scanned_cells() }.map_err(to_sdk_err)
	}

	fn last_bytes(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError> {
		class_keyspace(self.class, keyspace)?;
		let range = GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.to_bound().map(<[u8]>::to_vec),
			end: end.to_bound().map(<[u8]>::to_vec),
		};
		// SAFETY: host is the &'a mut dyn HostContext InProcessContext::new was built from;
		// PhantomData keeps that borrow live for 'a and this handle holds it exclusively.
		unsafe { (*self.host).state_last(range) }.map_err(to_sdk_err)
	}
}

impl<C> ClassState<C> for InProcessClassState<'_, C>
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
