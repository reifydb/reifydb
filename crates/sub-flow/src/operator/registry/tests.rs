// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::Debug,
	sync::{Arc, Mutex},
};

use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::flow::OperatorCapability,
};
use reifydb_sdk::flow::port::OperatorDescriptor;
use tracing::{
	Event, Level, Subscriber,
	field::{Field, Visit},
	subscriber::with_default,
};
use tracing_subscriber::{
	Layer, Registry,
	layer::{Context, SubscriberExt},
};

use super::{CustomOperatorEntry, OperatorFactory, OperatorSource};

pub(crate) fn native_entry(name: &str, factory: OperatorFactory) -> CustomOperatorEntry {
	CustomOperatorEntry {
		descriptor: OperatorDescriptor {
			name: name.to_string(),
			version: "0.0.1".to_string(),
			description: "test-only operator".to_string(),
			parameters: Vec::new(),
			input: Vec::new(),
			output: Vec::new(),
			capabilities: OperatorCapability::STANDARD.to_vec(),
			class: OperatorClass::Unmanaged,
			window: WindowRequirements {
				takes_window: false,
				kinds: &[],
				domain: WindowSizeDomain::Time,
				needs: WindowNeeds::NONE,
			},
		},
		source: OperatorSource::Native("test"),
		factory,
	}
}

struct Messages(Arc<Mutex<Vec<(Level, String)>>>);

struct Message(String);

impl Visit for Message {
	fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
		if field.name() == "message" {
			self.0 = format!("{value:?}");
		}
	}
}

impl<S: Subscriber> Layer<S> for Messages {
	fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
		let mut message = Message(String::new());
		event.record(&mut message);
		let level = *event.metadata().level();
		if level <= Level::WARN {
			self.0.lock().unwrap().push((level, message.0));
		}
	}
}

pub(crate) fn logged(run: impl FnOnce()) -> Vec<(Level, String)> {
	let messages = Arc::new(Mutex::new(Vec::new()));
	with_default(Registry::default().with(Messages(messages.clone())), run);
	let messages = messages.lock().unwrap();
	messages.clone()
}
