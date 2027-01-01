// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem::take,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
		mpsc::{Receiver, Sender, channel},
	},
	thread::JoinHandle,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::internal_error;
use reifydb_runtime::{
	fatal::describe_payload,
	pool::WORKER_STACK_BYTES,
	shutdown::ShutdownErrors,
	sync::{
		mutex::Mutex,
		thread::{Builder, current},
	},
};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::uuid::Uuid7,
};

use crate::consumer::DurableSubscriptionConsumers;

enum Handover {
	Records {
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	},
	Closed {
		consumer: DurableConsumerId,
		reason: Option<Diagnostic>,
	},
	End,
}

pub struct CallbackThread {
	handovers: Sender<Handover>,
	busy: Arc<AtomicBool>,
}

impl CallbackThread {
	pub fn start(
		consumers: &DurableSubscriptionConsumers,
		connection: Uuid7,
		subscription: &str,
		callback: Arc<dyn DurableSubscriptionDelivery>,
	) -> Result<Arc<dyn DurableSubscriptionDelivery>, ValueError> {
		let (handovers, received) = channel();
		let busy = Arc::new(AtomicBool::new(false));
		let handle = Builder::new()
			.name(format!("durable-callback {}", subscription.escape_debug()))
			.stack_size(WORKER_STACK_BYTES)
			.spawn({
				let consumers = consumers.clone();
				let busy = busy.clone();
				move || run(consumers, connection, callback, received, busy)
			})
			.map_err(|error| {
				internal_error!(
					"no callback thread for durable subscription {}: {}",
					subscription,
					error
				)
			})?;
		consumers.0.callbacks.add(RunningThread {
			handovers: handovers.clone(),
			handle,
		});
		Ok(Arc::new(Self {
			handovers,
			busy,
		}))
	}
}

impl DurableSubscriptionDelivery for CallbackThread {
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery {
		self.busy.store(true, Ordering::SeqCst);
		match self.handovers.send(Handover::Records {
			consumer,
			layout,
			rows,
		}) {
			Ok(()) => DurableDelivery::Delivered,
			Err(_) => DurableDelivery::Disconnected,
		}
	}

	fn deliver_closed(&self, consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery {
		match self.handovers.send(Handover::Closed {
			consumer,
			reason,
		}) {
			Ok(()) => DurableDelivery::Delivered,
			Err(_) => DurableDelivery::Disconnected,
		}
	}

	fn is_busy(&self) -> bool {
		self.busy.load(Ordering::SeqCst)
	}
}

impl Drop for CallbackThread {
	fn drop(&mut self) {
		let _ = self.handovers.send(Handover::End);
	}
}

fn run(
	consumers: DurableSubscriptionConsumers,
	connection: Uuid7,
	callback: Arc<dyn DurableSubscriptionDelivery>,
	handovers: Receiver<Handover>,
	busy: Arc<AtomicBool>,
) {
	for handover in handovers {
		match handover {
			Handover::Records {
				consumer,
				layout,
				rows,
			} => {
				callback.deliver_records(consumer, layout, rows);
				busy.store(false, Ordering::SeqCst);
				consumers.callback_done(connection, consumer);
			}
			Handover::Closed {
				consumer,
				reason,
			} => {
				callback.deliver_closed(consumer, reason);
			}
			Handover::End => return,
		}
	}
}

#[derive(Default)]
pub(crate) struct CallbackThreads(Mutex<Threads>);

#[derive(Default)]
struct Threads {
	running: Vec<RunningThread>,
	failed: Vec<String>,
}

struct RunningThread {
	handovers: Sender<Handover>,
	handle: JoinHandle<()>,
}

impl CallbackThreads {
	fn add(&self, thread: RunningThread) {
		let mut threads = self.0.lock();
		let finished: Vec<RunningThread> =
			threads.running.extract_if(.., |running| running.handle.is_finished()).collect();
		for finished in finished {
			let name = finished.handle.thread().name().unwrap_or_default().to_string();
			if let Err(payload) = finished.handle.join() {
				threads.failed.push(format!("{name} panicked: {}", describe_payload(&payload)));
			}
		}
		threads.running.push(thread);
	}

	pub(crate) fn join(&self, errors: &mut ShutdownErrors) {
		let Threads {
			running,
			failed,
		} = take(&mut *self.0.lock());
		for thread in &running {
			let _ = thread.handovers.send(Handover::End);
		}
		for failure in failed {
			errors.fail("callback", failure);
		}
		for thread in running {
			if thread.handle.thread().id() == current().id() {
				continue;
			}
			let name = thread.handle.thread().name().unwrap_or_default().to_string();
			if let Err(payload) = thread.handle.join() {
				errors.fail("callback", format!("{name} panicked: {}", describe_payload(&payload)));
			}
		}
	}
}

#[cfg(test)]
mod tests;
