// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_single_threaded)]
use std::cell::RefCell;
#[cfg(reifydb_single_threaded)]
use std::rc::Rc;
#[cfg(not(reifydb_single_threaded))]
use std::time::Duration;

use cfg_if::cfg_if;
#[cfg(not(reifydb_single_threaded))]
use tokio::{sync::oneshot, time::timeout};

#[cfg(not(reifydb_single_threaded))]
use super::mailbox::AskError;
#[cfg(not(reifydb_single_threaded))]
use crate::context::stop::StopOnDrop;
use crate::context::stop::StopSignal;

cfg_if! {
	if #[cfg(reifydb_single_threaded)] {


		pub struct Reply<T>(Rc<RefCell<Option<T>>>);


		pub struct ReplyReceiver<T>(Rc<RefCell<Option<T>>>);

// SAFETY: DST and WASM are single-threaded, so the Rc/RefCell slot never crosses a thread boundary.
		unsafe impl<T> Send for Reply<T> {}
		unsafe impl<T> Sync for Reply<T> {}
		unsafe impl<T> Send for ReplyReceiver<T> {}
		unsafe impl<T> Sync for ReplyReceiver<T> {}


		pub fn reply_channel<T>() -> (Reply<T>, ReplyReceiver<T>) {
			let slot = Rc::new(RefCell::new(None));
			(Reply(Rc::clone(&slot)), ReplyReceiver(slot))
		}

		impl<T> Reply<T> {

			pub fn stop_signal(&self) -> StopSignal {
				StopSignal::never()
			}

			pub fn send(self, value: T) {
				*self.0.borrow_mut() = Some(value);
			}
		}

		impl<T> ReplyReceiver<T> {

			pub fn try_recv(&self) -> Option<T> {
				self.0.borrow_mut().take()
			}
		}
	} else {

		pub struct Reply<T>(oneshot::Sender<T>, StopSignal);


		pub struct ReplyReceiver<T>(oneshot::Receiver<T>, StopOnDrop);


		pub fn reply_channel<T>() -> (Reply<T>, ReplyReceiver<T>) {
			let (tx, rx) = oneshot::channel();
			let stop = StopSignal::new();
			(Reply(tx, stop.clone()), ReplyReceiver(rx, StopOnDrop(stop)))
		}

		impl<T> Reply<T> {

			pub fn stop_signal(&self) -> StopSignal {
				self.1.clone()
			}

			pub fn send(self, value: T) {
				let _ = self.0.send(value);
			}
		}

		impl<T> ReplyReceiver<T> {

			pub async fn recv(self) -> Result<T, AskError> {
				let Self(receiver, _stop) = self;
				receiver.await.map_err(|_| AskError::ResponseClosed)
			}

			pub async fn recv_within(self, limit: Duration) -> Result<T, AskError> {
				let Self(mut receiver, StopOnDrop(ref stop)) = self;
				let answer = match timeout(limit, &mut receiver).await {
					Ok(answer) => answer,
					Err(_) if stop.stop() => return Err(AskError::TimedOut),
					Err(_) => {
						let answer = receiver.await;
						if stop.is_stopped() {
							return Err(AskError::TimedOut);
						}
						answer
					}
				};
				answer.map_err(|_| AskError::ResponseClosed)
			}

			pub fn blocking_recv(self) -> Result<T, AskError> {
				self.0.blocking_recv().map_err(|_| AskError::ResponseClosed)
			}
		}
	}
}
