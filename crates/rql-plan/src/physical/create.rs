// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::view::ViewColumnToCreate;
use reifydb_model::{
	interface::catalog::{
		namespace::Namespace,
		partition::PartitionColumn,
		queue::{QueueDispatch, QueueDone, QueueRetry},
		ringbuffer::EvictionVisibility,
	},
	row::Ttl,
};
use reifydb_value::{fragment::Fragment, value::duration::Duration};

use crate::physical::PhysicalPlan;

#[derive(Debug)]
pub struct CreateDurableSubscriptionNode {
	pub namespace: Namespace,
	pub subscription: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: Box<PhysicalPlan>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

#[derive(Debug)]
pub struct WindowedViewGroupMember {
	pub namespace: Option<Namespace>,
	pub view: Fragment,
	pub duration: Duration,
	pub ttl: Option<Ttl>,
	pub ttl_eviction: EvictionVisibility,
	pub as_clause: Box<PhysicalPlan>,
}
