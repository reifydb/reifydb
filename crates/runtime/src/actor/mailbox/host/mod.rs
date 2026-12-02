// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_types)]

use std::{fmt, sync, sync::Arc};

use crossbeam_channel::{
	Receiver, SendError as CcSendError, Sender, TrySendError as CcTrySendError, bounded, unbounded,
};

use super::{ActorRef, SendError};
use crate::context::clock::{Clock, Instant};

pub struct ActorRefInner<M> {
	pub(crate) tx: Sender<(Instant, M)>,
	notify: Arc<sync::OnceLock<Arc<dyn Fn() + Send + Sync>>>,
	clock: Clock,
}

impl<M> Clone for ActorRefInner<M> {
	fn clone(&self) -> Self {
		Self {
			tx: self.tx.clone(),
			notify: Arc::clone(&self.notify),
			clock: self.clock.clone(),
		}
	}
}

impl<M> fmt::Debug for ActorRefInner<M> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ActorRefInner").field("capacity", &self.tx.capacity()).finish()
	}
}

impl<M: Send> ActorRefInner<M> {
	pub(crate) fn new(tx: Sender<(Instant, M)>, clock: Clock) -> Self {
		Self {
			tx,
			notify: Arc::new(sync::OnceLock::new()),
			clock,
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn set_notify(&self, f: Arc<dyn Fn() + Send + Sync>) {
		let _ = self.notify.set(f);
	}

	pub fn send(&self, msg: M) -> Result<(), SendError<M>> {
		match self.tx.try_send((self.clock.instant(), msg)) {
			Ok(()) => {
				if let Some(f) = self.notify.get() {
					f();
				}
				Ok(())
			}
			Err(CcTrySendError::Disconnected((_, m))) => Err(SendError::Closed(m)),
			Err(CcTrySendError::Full((_, m))) => Err(SendError::Full(m)),
		}
	}

	pub fn send_blocking(&self, msg: M) -> Result<(), SendError<M>> {
		match self.tx.send((self.clock.instant(), msg)) {
			Ok(()) => {
				if let Some(f) = self.notify.get() {
					f();
				}
				Ok(())
			}
			Err(CcSendError((_, m))) => Err(SendError::Closed(m)),
		}
	}

	pub fn is_alive(&self) -> bool {
		!self.tx.is_empty() || self.tx.capacity().is_some()
	}
}

pub(crate) struct Mailbox<M> {
	#[cfg_attr(reifydb_loom, allow(dead_code))]
	pub(crate) rx: Receiver<(Instant, M)>,
	#[cfg_attr(reifydb_loom, allow(dead_code))]
	pub(crate) tx: Sender<(Instant, M)>,
}

pub(crate) fn create_mailbox<M: Send>(capacity: Option<usize>, clock: Clock) -> (ActorRef<M>, Mailbox<M>) {
	let (tx, rx) = match capacity {
		None => unbounded(),
		Some(n) => bounded(n),
	};

	(
		ActorRef::from_inner(ActorRefInner::new(tx.clone(), clock)),
		Mailbox {
			rx,
			tx,
		},
	)
}

#[cfg(test)]
mod tests;
