// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
use std::cell::{Cell, RefCell};
use std::fmt;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
use std::mem;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
use std::rc::Rc;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
use std::sync::Arc;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
use std::sync::atomic::AtomicBool;
#[cfg(reifydb_target = "wasm")]
use std::time::Duration;

use cfg_if::cfg_if;

#[cfg(reifydb_target = "wasm")]
use crate::actor::timers::wasm::schedule_once_fn;

#[cfg(not(reifydb_single_threaded))]
pub(crate) mod host;

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
pub(crate) mod wasm;

#[cfg(reifydb_dst)]
pub(crate) mod dst;

cfg_if! {
	if #[cfg(reifydb_dst)] {
		type ActorRefInnerImpl<M> = dst::ActorRefInner<M>;
	} else if #[cfg(not(reifydb_single_threaded))] {
		type ActorRefInnerImpl<M> = host::ActorRefInner<M>;
	} else {
		type ActorRefInnerImpl<M> = wasm::ActorRefInner<M>;
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError<M> {
	Closed(M),

	Full(M),
}

impl<M> SendError<M> {
	#[inline]
	pub fn into_inner(self) -> M {
		match self {
			SendError::Closed(m) => m,
			SendError::Full(m) => m,
		}
	}
}

impl<M: fmt::Debug> fmt::Display for SendError<M> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			SendError::Closed(_) => write!(f, "actor mailbox closed"),
			SendError::Full(_) => write!(f, "actor mailbox full"),
		}
	}
}

impl<M: fmt::Debug> error::Error for SendError<M> {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskError {
	SendFailed,

	ResponseClosed,
}

impl fmt::Display for AskError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			AskError::SendFailed => write!(f, "failed to send ask request"),
			AskError::ResponseClosed => write!(f, "response channel closed"),
		}
	}
}

impl error::Error for AskError {}

pub struct ActorRef<M> {
	inner: ActorRefInnerImpl<M>,
}

impl<M> Clone for ActorRef<M> {
	#[inline]
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
		}
	}
}

impl<M> fmt::Debug for ActorRef<M> {
	#[inline]
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.inner.fmt(f)
	}
}

// SAFETY: under reifydb_single_threaded there is no second thread, so an ActorRef can never be reached
// from another one. These impls only satisfy Send + Sync bounds and never back a real transfer.
#[cfg(reifydb_single_threaded)]
unsafe impl<M> Send for ActorRef<M> {}

#[cfg(reifydb_single_threaded)]
unsafe impl<M> Sync for ActorRef<M> {}

impl<M> ActorRef<M> {
	#[inline]
	pub(crate) fn from_inner(inner: ActorRefInnerImpl<M>) -> Self {
		Self {
			inner,
		}
	}
}

#[cfg(not(reifydb_single_threaded))]
impl<M: Send> ActorRef<M> {
	#[inline]
	pub(crate) fn new(tx: Sender<(Instant, M)>, clock: Clock) -> Self {
		Self {
			inner: host::ActorRefInner::new(tx, clock),
		}
	}

	#[cfg(not(reifydb_loom))]
	pub(crate) fn set_system(&self, spawner: ActorSpawner) {
		self.inner.set_system(spawner)
	}

	#[cfg(not(reifydb_loom))]
	pub fn system(&self) -> Option<ActorSystem> {
		self.inner.system()
	}

	#[cfg(not(reifydb_loom))]
	#[inline]
	pub(crate) fn set_notify(&self, f: sync::Arc<dyn Fn() + Send + Sync>) {
		self.inner.set_notify(f)
	}

	#[inline]
	pub fn send(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[inline]
	pub fn send_deferred(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[inline]
	pub fn send_blocking(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send_blocking(msg)
	}
}

#[cfg(reifydb_dst)]
impl<M> ActorRef<M> {
	pub fn system(&self) -> Option<ActorSystem> {
		self.inner.system()
	}

	#[inline]
	pub fn send(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[inline]
	pub fn send_deferred(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[inline]
	pub fn send_blocking(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send_blocking(msg)
	}

	#[inline]
	pub fn is_alive(&self) -> bool {
		self.inner.is_alive()
	}

	#[inline]
	pub(crate) fn mark_stopped(&self) {
		self.inner.mark_stopped()
	}

	pub(crate) fn set_system(&self, spawner: ActorSpawner) {
		self.inner.set_system(spawner)
	}

	#[inline]
	pub(crate) fn set_notify(&self, f: Box<dyn Fn()>) {
		self.inner.set_notify(f)
	}
}

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
pub(crate) struct Processor<M> {
	handler: Option<Box<dyn FnMut(M)>>,
}

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
impl<M> Default for Processor<M> {
	fn default() -> Self {
		Self {
			handler: None,
		}
	}
}

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
impl<M> Processor<M> {
	pub(crate) fn install(&mut self, handler: Box<dyn FnMut(M)>) {
		self.handler = Some(handler);
	}

	pub(crate) fn process(&mut self, message: M) -> Option<M> {
		let Some(handler) = self.handler.as_mut() else {
			return Some(message);
		};
		handler(message);
		None
	}

	pub(crate) fn take(&mut self) -> Processor<M> {
		mem::take(self)
	}
}

#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
impl<M> ActorRef<M> {
	#[inline]
	pub(crate) fn from_wasm_inner(
		processor: Rc<RefCell<Processor<M>>>,
		alive: Arc<AtomicBool>,
		queue: Rc<RefCell<Vec<M>>>,
		processing: Rc<Cell<bool>>,
	) -> Self {
		Self {
			inner: wasm::ActorRefInner::new(processor, alive, queue, processing),
		}
	}

	#[inline]
	pub fn send(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[cfg(reifydb_target = "wasm")]
	pub fn send_deferred(&self, msg: M) -> Result<(), SendError<M>>
	where
		M: Send + 'static,
	{
		if !self.is_alive() {
			return Err(SendError::Closed(msg));
		}
		schedule_once_fn(self.clone(), Duration::ZERO, move || msg);
		Ok(())
	}

	#[cfg(reifydb_target = "wasi")]
	#[inline]
	pub fn send_deferred(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send(msg)
	}

	#[inline]
	pub fn send_blocking(&self, msg: M) -> Result<(), SendError<M>> {
		self.inner.send_blocking(msg)
	}

	#[inline]
	pub(crate) fn is_alive(&self) -> bool {
		self.inner.is_alive()
	}

	#[inline]
	pub(crate) fn mark_stopped(&self) {
		self.inner.mark_stopped()
	}

	#[inline]
	pub(crate) fn processor(&self) -> &Rc<RefCell<Processor<M>>> {
		&self.inner.processor
	}
}

use std::error;
#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
use std::sync;

#[cfg(not(reifydb_single_threaded))]
use crossbeam_channel::Sender;
#[cfg(reifydb_dst)]
pub(crate) use dst::create_mailbox as create_dst_mailbox;
#[cfg(not(reifydb_single_threaded))]
pub(crate) use host::create_mailbox;
#[cfg(all(reifydb_single_threaded, not(reifydb_dst)))]
pub(crate) use wasm::create_actor_ref;

#[cfg(any(reifydb_dst, all(not(reifydb_single_threaded), not(reifydb_loom))))]
use crate::actor::system::{ActorSpawner, ActorSystem};
#[cfg(not(reifydb_single_threaded))]
use crate::context::clock::{Clock, Instant};
