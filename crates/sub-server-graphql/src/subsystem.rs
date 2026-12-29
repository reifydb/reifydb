// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	io,
	net::SocketAddr,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_model::{
	error::CoreError,
	interface::version::{ComponentType, HasVersion, SystemVersion},
};
use reifydb_runtime::{
	shutdown::{Shutdown, ShutdownErrors},
	sync::mutex::Mutex,
};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem};
use reifydb_sub_server::serve::{LimitedListener, serve_http};
use reifydb_sub_subscription_ephemeral::poller::StoreBackedPoller;
use reifydb_value::error::ValueError;
use tokio::{
	net::TcpListener,
	runtime::Handle,
	sync::{Semaphore, oneshot, watch},
};
use tracing::info;

use crate::{routes::router, state::GraphqlServerState};

pub struct GraphqlSubsystem {
	pub(crate) local_addr: Option<SocketAddr>,
	pub(crate) running: Arc<AtomicBool>,
	pub(crate) shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
	pub(crate) stopped_rx: Mutex<Option<oneshot::Receiver<io::Result<()>>>>,
	pub(crate) handle: Handle,
	pub(crate) sockets_tx: watch::Sender<bool>,
}

impl GraphqlSubsystem {
	pub fn new(
		bind_addr: Option<String>,
		state: GraphqlServerState,
		handle: Handle,
		sockets_tx: watch::Sender<bool>,
		poller: Option<Arc<StoreBackedPoller>>,
	) -> Result<Self, ValueError> {
		let mut subsystem = Self {
			local_addr: None,
			running: Arc::new(AtomicBool::new(true)),
			shutdown_tx: Mutex::new(None),
			stopped_rx: Mutex::new(None),
			handle,
			sockets_tx,
		};
		if let Some(poller) = poller {
			let registry = state.registry.clone();
			let shutdown = state.shutdown.clone();
			subsystem.handle.spawn(async move { poller.run_loop(registry, shutdown).await });
		}
		if let Some(addr) = bind_addr {
			subsystem.start(&addr, state)?;
		}
		Ok(subsystem)
	}

	fn start(&mut self, addr: &str, state: GraphqlServerState) -> Result<(), ValueError> {
		let listener = self.handle.block_on(TcpListener::bind(addr)).map_err(|error| {
			CoreError::SubsystemBindFailed {
				addr: addr.to_string(),
				reason: error.to_string(),
			}
		})?;
		let local_addr = listener.local_addr().map_err(|error| CoreError::SubsystemAddressUnavailable {
			reason: error.to_string(),
		})?;
		info!("GraphQL server bound to {local_addr}");
		self.local_addr = Some(local_addr);
		let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
		let (stopped_tx, stopped_rx) = oneshot::channel();
		let running = self.running.clone();
		let listener = LimitedListener {
			listener,
			semaphore: Arc::new(Semaphore::new(state.state.connections_max().connections())),
			client_wait_max: state.state.client_wait_max(),
			name: "GraphQL server",
		};
		self.handle.spawn(async move {
			let served = serve_http(listener, router(state), shutdown_rx).await;
			running.store(false, Ordering::SeqCst);
			let _ = stopped_tx.send(served);
			info!("GraphQL server stopped");
		});
		*self.shutdown_tx.lock() = Some(shutdown_tx);
		*self.stopped_rx.lock() = Some(stopped_rx);
		Ok(())
	}

	pub fn local_addr(&self) -> Option<SocketAddr> {
		self.local_addr
	}

	pub fn port(&self) -> Option<u16> {
		self.local_addr.map(|addr| addr.port())
	}
}

impl HasVersion for GraphqlSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: "sub-server-graphql".to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "GraphQL server subsystem for query handling".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

impl Shutdown for GraphqlSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("graphql");
		let _ = self.sockets_tx.send(true);
		if let Some(shutdown) = self.shutdown_tx.lock().take() {
			let _ = shutdown.send(());
		}
		let stopped = self.stopped_rx.lock().take();
		if let Some(stopped) = stopped {
			match self.handle.block_on(stopped) {
				Ok(Ok(())) => {}
				Ok(Err(error)) => errors.fail("server", error),
				Err(error) => errors.fail("server", error),
			}
		}
		self.running.store(false, Ordering::SeqCst);
		errors.finish()
	}
}

impl Subsystem for GraphqlSubsystem {
	fn name(&self) -> &'static str {
		"graphql"
	}

	fn is_running(&self) -> bool {
		self.running.load(Ordering::SeqCst)
	}

	fn health_status(&self) -> HealthStatus {
		match self.is_running() {
			true => HealthStatus::Healthy,
			false => HealthStatus::Failed {
				description: "Not running".to_string(),
			},
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}
}
