// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::{Any, TypeId, type_name},
	collections::HashMap,
	sync::Arc,
};

use reifydb_runtime::{actor::system::ActorSpawner, sync::rwlock::RwLock};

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
	fn on_any(&self, event: Box<dyn Any + Send>);
	fn as_any(&self) -> &dyn Any;
}

struct EventListenerListImpl<E> {
	listeners: Vec<Arc<dyn EventListener<E>>>,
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

	fn add(&mut self, listener: Arc<dyn EventListener<E>>) {
		self.listeners.push(listener);
	}
}

impl<E> EventListenerList for EventListenerListImpl<E>
where
	E: Event,
{
	fn on_any(&self, event: Box<dyn Any + Send>) {
		if let Ok(event) = event.downcast::<E>() {
			for listener in &self.listeners {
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
}

#[derive(Clone)]
pub struct EventBus {
	spawner: ActorSpawner,
	listeners: Arc<Listeners>,
}

impl EventBus {
	pub fn new(spawner: &ActorSpawner) -> Self {
		Self {
			spawner: spawner.clone(),
			listeners: Arc::new(Listeners {
				map: RwLock::new(HashMap::new()),
			}),
		}
	}

	pub fn register<E, L>(&self, listener: L)
	where
		E: Event,
		L: EventListener<E>,
	{
		if self.shutting_down() {
			return;
		}

		let type_id = TypeId::of::<E>();
		let mut map = self.listeners.map.write();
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
		list.add(Arc::new(listener));
		map.insert(type_id, Arc::new(list));
	}

	pub fn emit<E>(&self, event: E)
	where
		E: Event,
	{
		if self.shutting_down() {
			return;
		}

		let list = {
			let map = self.listeners.map.read();
			map.get(&TypeId::of::<E>()).cloned()
		};
		let Some(list) = list else {
			return;
		};
		list.on_any(event.into_any());
	}

	fn shutting_down(&self) -> bool {
		self.spawner.cancellation_token().is_none_or(|token| token.is_cancelled())
	}
}

#[cfg(test)]
pub mod tests;
