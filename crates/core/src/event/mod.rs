// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::{Any, TypeId, type_name},
	collections::HashMap,
	sync,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::ActorSpawner,
		traits::{Actor, Directive},
	},
	sync::rwlock::RwLock,
};
use sync::mpsc::Sender;

pub mod catalog;
pub mod lifecycle;
pub mod operator;
#[macro_use]
pub mod r#macro;
pub mod metric;
pub mod transaction;

pub trait Event: Any + Send + Sync + Clone + 'static {
	fn as_any(&self) -> &dyn Any;
	fn into_any(self) -> Box<dyn Any + Send>;
}

pub trait EventListener<E>: Send + Sync + 'static
where
	E: Event,
{
	fn on(&self, event: &E);
}

trait EventListenerList: Any + Send + Sync {
	fn on_any(&self, event: Box<dyn Any + Send>, emitted_at: Option<u64>);
	fn as_any(&self) -> &dyn Any;
}

struct EventListenerListImpl<E> {
	listeners: Vec<(u64, Arc<dyn EventListener<E>>)>,
}

impl<E> Clone for EventListenerListImpl<E> {
	fn clone(&self) -> Self {
		Self {
			listeners: self.listeners.clone(),
		}
	}
}

impl<E> EventListenerListImpl<E>
where
	E: Event,
{
	fn new() -> Self {
		Self {
			listeners: Vec::new(),
		}
	}

	fn add(&mut self, registered_at: u64, listener: Arc<dyn EventListener<E>>) {
		self.listeners.push((registered_at, listener));
	}
}

impl<E> EventListenerList for EventListenerListImpl<E>
where
	E: Event,
{
	fn on_any(&self, event: Box<dyn Any + Send>, emitted_at: Option<u64>) {
		if let Ok(event) = event.downcast::<E>() {
			for (registered_at, listener) in &self.listeners {
				if let Some(at) = emitted_at
					&& *registered_at > at
				{
					continue;
				}
				listener.on(&*event);
			}
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}
}

struct Listeners {
	map: RwLock<HashMap<TypeId, Arc<dyn EventListenerList>>>,
	registrations: AtomicU64,
	stopped: AtomicBool,
}

struct EventEnvelope {
	type_id: TypeId,
	event: Box<dyn Any + Send>,
	emitted_at: u64,
}

enum EventBusMessage {
	Emit(EventEnvelope),
	WaitForCompletion(Sender<()>),
}

struct EventBusActor {
	listeners: Arc<Listeners>,
}

impl Actor for EventBusActor {
	type State = ();
	type Message = EventBusMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			EventBusMessage::Emit(envelope) => {
				let list = {
					let map = self.listeners.map.read();
					map.get(&envelope.type_id).cloned()
				};
				if let Some(list) = list {
					list.on_any(envelope.event, Some(envelope.emitted_at));
				}
			}
			EventBusMessage::WaitForCompletion(tx) => {
				let _ = tx.send(());
			}
		}
		Directive::Continue
	}

	fn post_stop(&self) {
		self.listeners.stopped.store(true, Ordering::SeqCst);
	}
}

#[derive(Clone)]
pub struct EventBus {
	actor_ref: ActorRef<EventBusMessage>,
	spawner: ActorSpawner,
	listeners: Arc<Listeners>,
}

impl EventBus {
	pub fn new(spawner: &ActorSpawner) -> Self {
		let listeners = Arc::new(Listeners {
			map: RwLock::new(HashMap::new()),
			registrations: AtomicU64::new(0),
			stopped: AtomicBool::new(false),
		});
		let handle = spawner.spawn_signal(
			"event-bus",
			EventBusActor {
				listeners: listeners.clone(),
			},
		);
		Self {
			actor_ref: handle.actor_ref().clone(),
			spawner: spawner.clone(),
			listeners,
		}
	}

	pub fn register<E, L>(&self, listener: L)
	where
		E: Event,
		L: EventListener<E>,
	{
		if self.listeners.stopped.load(Ordering::SeqCst) {
			let shutting_down = self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
			assert!(
				shutting_down,
				"the event bus rejected a listener for {} while the system was running; the \
				 listener would never install and every later event of this type is lost silently",
				type_name::<E>()
			);
			return;
		}

		let type_id = TypeId::of::<E>();
		let mut map = self.listeners.map.write();
		let registered_at = self.listeners.registrations.fetch_add(1, Ordering::SeqCst) + 1;
		let mut list = match map.get(&type_id) {
			Some(existing) => existing
				.as_any()
				.downcast_ref::<EventListenerListImpl<E>>()
				.unwrap_or_else(|| {
					panic!("event listener list for {} has the wrong type", type_name::<E>())
				})
				.clone(),
			None => EventListenerListImpl::<E>::new(),
		};
		list.add(registered_at, Arc::new(listener));
		map.insert(type_id, Arc::new(list));
	}

	pub fn emit<E>(&self, event: E)
	where
		E: Event,
	{
		let emitted_at = self.listeners.registrations.load(Ordering::SeqCst);
		let type_id = TypeId::of::<E>();
		if self.actor_ref
			.send(EventBusMessage::Emit(EventEnvelope {
				type_id,
				event: event.into_any(),
				emitted_at,
			}))
			.is_err()
		{
			let shutting_down = self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
			assert!(
				shutting_down,
				"the event bus rejected a {} while the system was running; dropping it silently \
				 loses a post-commit update no subscriber will ever see",
				type_name::<E>()
			);
		}
	}

	pub fn emit_inline<E>(&self, event: E)
	where
		E: Event,
	{
		if self.listeners.stopped.load(Ordering::SeqCst) {
			let shutting_down = self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
			assert!(
				shutting_down,
				"the event bus is stopped while the system is running, so a {} raised inline reaches \
				 no listener and its update is lost silently",
				type_name::<E>()
			);
			return;
		}
		let list = {
			let map = self.listeners.map.read();
			map.get(&TypeId::of::<E>()).cloned()
		};
		let Some(list) = list else {
			return;
		};
		list.on_any(event.into_any(), None);
	}

	/// Waits until the bus has drained everything queued ahead of this call.
	///
	/// Under dst the caller's thread is also the thread that steps the actor system, so it drives
	/// the system to quiescence itself and then picks the reply up without blocking. A blocking
	/// receive here would park the only thread that can run the bus actor, so the reply it waits
	/// for could never be sent; that deadlocks subsystem start-up before any test can run.
	#[cfg(reifydb_dst)]
	pub fn wait_for_completion(&self) {
		let (tx, rx) = sync::mpsc::channel();
		if self.actor_ref.send(EventBusMessage::WaitForCompletion(tx)).is_err() {
			return;
		}
		if self.spawner.is_alive() {
			self.spawner.system().run_until_idle();
		}
		let _ = rx.try_recv();
	}

	/// Waits until the bus has drained everything queued ahead of this call.
	///
	/// Off dst the bus actor runs on its own thread (host) or inline on `send` (wasm), so a
	/// blocking receive is both correct and the cheapest way to wait.
	#[cfg(not(reifydb_dst))]
	pub fn wait_for_completion(&self) {
		let (tx, rx) = sync::mpsc::channel();
		let _ = self.actor_ref.send(EventBusMessage::WaitForCompletion(tx));
		let _ = rx.recv();
	}
}

#[cfg(test)]
pub mod tests;
