// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_model::metrics::heap::HeapSize;

use crate::flow::operator::{
	ManagedMount, ManagedOperator, MountedOperator, NostateMount, NostateOperator, OperatorMetadata,
	UnmanagedMount, UnmanagedOperator,
	column::row::{OutputRows, Row},
	context::Windowed,
	windowed::{
		operator::{CarryEmit, Emit, RollingKinds, WindowedOperator},
		row::{Carry, RowDriver},
		top_k::TopKDriver,
	},
};

type TopKey<T> = <<T as WindowedOperator>::Output as OutputRows>::Key;

type TopRow<T> = <<T as WindowedOperator>::Output as OutputRows>::Row;

pub type Mounted<T> = <<T as OperatorKind>::Kind as Kind<T>>::Mounted;

pub trait OperatorKind: Sized {
	type Kind: Kind<Self>;
}

pub trait Kind<T> {
	type Mounted: MountedOperator + OperatorMetadata + 'static;
}

pub struct ManagedKind;

pub struct UnmanagedKind;

pub struct NostateKind;

pub struct WindowedKind;

pub struct CarryKind;

pub struct TopKKind;

impl<T> Kind<T> for ManagedKind
where
	T: ManagedOperator + 'static,
{
	type Mounted = ManagedMount<T>;
}

impl<T> Kind<T> for UnmanagedKind
where
	T: UnmanagedOperator + 'static,
{
	type Mounted = UnmanagedMount<T>;
}

impl<T> Kind<T> for NostateKind
where
	T: NostateOperator + 'static,
{
	type Mounted = NostateMount<T>;
}

impl<T> Kind<T> for WindowedKind
where
	T: Emit + 'static,
	T::Output: Row,
	for<'a> &'a T::GroupKey: IntoEncodedKey,
	RowDriver<T>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
{
	type Mounted = RowDriver<T>;
}

impl<T> Kind<T> for CarryKind
where
	T: CarryEmit + 'static,
	T::Output: Row + Clone + Debug + StateCodec + HeapSize,
	for<'a> &'a T::GroupKey: IntoEncodedKey,
	RowDriver<T, Carry>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
{
	type Mounted = RowDriver<T, Carry>;
}

impl<T> Kind<T> for TopKKind
where
	T: Emit + 'static,
	T::Kinds: RollingKinds,
	T::Output: OutputRows + IntoIterator<Item = (TopKey<T>, TopRow<T>)>,
	for<'a> &'a T::GroupKey: IntoEncodedKey,
	for<'a> &'a TopKey<T>: IntoEncodedKey,
	TopKDriver<T>: MountedOperator<Class = Windowed> + OperatorMetadata + 'static,
{
	type Mounted = TopKDriver<T>;
}
