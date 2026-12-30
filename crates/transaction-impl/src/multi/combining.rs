// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr::null_mut;

#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::sync::{atomic::AtomicBool, once::OnceLock};
use reifydb_runtime::sync::{
	atomic::{AtomicPtr, AtomicU32, Ordering},
	cell::UnsafeCell,
	rwlock::RwLock,
	thread::{Thread, current, park, spin_loop},
};
use reifydb_value::reifydb_assertions;

const QUEUED: u32 = 0;
const DONE: u32 = 1;
const SPIN_ROUNDS: u32 = 16;

pub trait Servicer {
	type State;
	type Payload;

	fn serve(&self, state: &mut Self::State, payload: &mut Self::Payload);
}

struct Request<P> {
	payload: UnsafeCell<P>,
	state: AtomicU32,
	waiter: Thread,
	next: AtomicPtr<Request<P>>,
}

// SAFETY: payload is accessed exclusively by the enqueuing thread before push and after it
// observes DONE with Acquire ordering, and exclusively by the servicing thread between its
// Acquire drain of the queue and its Release store of DONE; state, waiter and next are Sync.
unsafe impl<P: Send> Sync for Request<P> {}

impl<P> Request<P> {
	fn new(payload: P) -> Self {
		Self {
			payload: UnsafeCell::new(payload),
			state: AtomicU32::new(QUEUED),
			waiter: current(),
			next: AtomicPtr::new(null_mut()),
		}
	}

	fn done(&self) -> bool {
		self.state.load(Ordering::Acquire) == DONE
	}
}

fn serve_request<S>(servicer: &S, state: &mut S::State, request: *mut Request<S::Payload>)
where
	S: Servicer,
{
	// SAFETY: the enqueuing thread keeps the request alive and does not touch its payload
	// until it observes the DONE stored below, so this thread has exclusive access to it.
	unsafe { (*request).payload.with_mut(|payload| servicer.serve(state, &mut *payload)) };
	// SAFETY: the waiter handle is cloned out before DONE is published, after which the
	// request memory may be dropped at any moment.
	let waiter = unsafe { (*request).waiter.clone() };
	// SAFETY: the request is still alive until the enqueuing thread observes this store.
	unsafe { (*request).state.store(DONE, Ordering::Release) };
	waiter.unpark();
}

pub struct CombiningQueue<P> {
	head: AtomicPtr<Request<P>>,
	#[cfg(not(reifydb_single_threaded))]
	sequencer_parked: AtomicBool,
	#[cfg(not(reifydb_single_threaded))]
	sequencer_active: AtomicBool,
	#[cfg(not(reifydb_single_threaded))]
	sequencer_stop: AtomicBool,
	#[cfg(not(reifydb_single_threaded))]
	sequencer_thread: OnceLock<Thread>,
}

impl<P: Send> Default for CombiningQueue<P> {
	fn default() -> Self {
		Self::new()
	}
}

impl<P: Send> CombiningQueue<P> {
	pub fn new() -> Self {
		Self {
			head: AtomicPtr::new(null_mut()),
			#[cfg(not(reifydb_single_threaded))]
			sequencer_parked: AtomicBool::new(false),
			#[cfg(not(reifydb_single_threaded))]
			sequencer_active: AtomicBool::new(false),
			#[cfg(not(reifydb_single_threaded))]
			sequencer_stop: AtomicBool::new(false),
			#[cfg(not(reifydb_single_threaded))]
			sequencer_thread: OnceLock::new(),
		}
	}

	pub fn commit<S>(&self, servicer: &S, lock: &RwLock<S::State>, payload: P) -> P
	where
		S: Servicer<Payload = P>,
	{
		let request = Request::new(payload);
		self.push(&request as *const Request<P> as *mut Request<P>);
		loop {
			if self.sequencer_active() {
				self.wake_sequencer();
			} else if let Some(mut state) = lock.try_write() {
				self.service_queue(servicer, &mut state, Some(&request));
				drop(state);
				if !self.is_empty() {
					self.wake_sequencer();
				}
				reifydb_assertions! {
					assert!(
						request.done(),
						"a committer that drained the queue under the exclusive lock \
						 must have serviced its own request"
					);
				}
			} else {
				self.wake_sequencer();
			}
			if request.done() {
				return request.payload.into_inner();
			}
			for _ in 0..SPIN_ROUNDS {
				spin_loop();
				if request.done() {
					return request.payload.into_inner();
				}
			}
			if self.sequencer_stopped() {
				let mut state = lock.write();
				self.service_queue(servicer, &mut state, None);
			}
			if request.done() {
				return request.payload.into_inner();
			}
			park();
		}
	}

	#[cfg(not(reifydb_single_threaded))]
	pub fn sequencer_loop<S>(&self, servicer: &S, lock: &RwLock<S::State>)
	where
		S: Servicer<Payload = P>,
	{
		self.sequencer_thread.set(current());
		loop {
			if self.sequencer_stop.load(Ordering::SeqCst) {
				let mut state = lock.write();
				self.service_queue(servicer, &mut state, None);
				return;
			}
			if self.is_empty() {
				self.sequencer_parked.swap(true, Ordering::SeqCst);
				if self.is_empty() && !self.sequencer_stop.load(Ordering::SeqCst) {
					park();
				}
				self.sequencer_parked.swap(false, Ordering::SeqCst);
				continue;
			}
			self.sequencer_active.store(true, Ordering::Relaxed);
			let mut state = lock.write();
			self.service_queue(servicer, &mut state, None);
			drop(state);
			self.sequencer_active.store(false, Ordering::Relaxed);
		}
	}

	#[cfg(not(reifydb_single_threaded))]
	pub fn stop_sequencer(&self) {
		self.sequencer_stop.store(true, Ordering::SeqCst);
		self.sequencer_parked.swap(false, Ordering::SeqCst);
		if let Some(sequencer) = self.sequencer_thread.get() {
			sequencer.unpark();
		}
	}

	fn service_queue<S>(&self, servicer: &S, state: &mut S::State, own: Option<&Request<P>>)
	where
		S: Servicer<Payload = P>,
	{
		loop {
			let mut request = self.drain_fifo();
			if request.is_null() {
				return;
			}
			while !request.is_null() {
				// SAFETY: after the drain this thread exclusively owns the list, and every
				// request in it is kept alive by its enqueuing thread until DONE.
				let next = unsafe { (*request).next.load(Ordering::Relaxed) };
				serve_request(servicer, state, request);
				request = next;
			}
			if own.is_some_and(|own| own.done()) {
				return;
			}
		}
	}

	fn push(&self, request: *mut Request<P>) {
		let mut head = self.head.load(Ordering::Relaxed);
		loop {
			// SAFETY: the request is not yet visible to any other thread, so storing its
			// next pointer cannot race.
			unsafe { (*request).next.store(head, Ordering::Relaxed) };
			match self.head.compare_exchange_weak(head, request, Ordering::SeqCst, Ordering::Relaxed) {
				Ok(_) => return,
				Err(observed) => head = observed,
			}
		}
	}

	fn drain_fifo(&self) -> *mut Request<P> {
		let mut lifo = self.head.swap(null_mut(), Ordering::Acquire);
		let mut fifo = null_mut();
		while !lifo.is_null() {
			// SAFETY: after the swap this thread exclusively owns the drained list, and
			// every request in it is kept alive by its enqueuing thread until DONE.
			let next = unsafe { (*lifo).next.load(Ordering::Relaxed) };
			// SAFETY: same exclusive ownership of the drained list as above.
			unsafe { (*lifo).next.store(fifo, Ordering::Relaxed) };
			fifo = lifo;
			lifo = next;
		}
		fifo
	}

	fn is_empty(&self) -> bool {
		self.head.load(Ordering::SeqCst).is_null()
	}

	#[cfg(not(reifydb_single_threaded))]
	fn sequencer_active(&self) -> bool {
		self.sequencer_active.load(Ordering::Relaxed)
	}

	#[cfg(reifydb_single_threaded)]
	fn sequencer_active(&self) -> bool {
		false
	}

	#[cfg(not(reifydb_single_threaded))]
	fn sequencer_stopped(&self) -> bool {
		self.sequencer_stop.load(Ordering::SeqCst)
	}

	#[cfg(reifydb_single_threaded)]
	fn sequencer_stopped(&self) -> bool {
		false
	}

	#[cfg(not(reifydb_single_threaded))]
	fn wake_sequencer(&self) {
		if self.sequencer_parked.swap(false, Ordering::SeqCst)
			&& let Some(sequencer) = self.sequencer_thread.get()
		{
			sequencer.unpark();
		}
	}

	#[cfg(reifydb_single_threaded)]
	fn wake_sequencer(&self) {}
}
