// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	net::SocketAddr,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
};

use reifydb_model::{
	error::CoreError,
	interface::version::{ComponentType, HasVersion, SystemVersion},
};
use reifydb_runtime::{
	shutdown::{Shutdown, ShutdownErrors},
	sync::{mutex::Mutex, rwlock::RwLock},
};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem};
use reifydb_sub_server::{
	accept::{BACKOFF_MIN, backoff_after_accept_error},
	state::AppState,
};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_sub_subscription_ephemeral::{poller::StoreBackedPoller, store::EphemeralSubscriptionStore};
use reifydb_value::error::ValueError;
use tokio::{
	io::{AsyncRead, AsyncWrite},
	net::{TcpListener, TcpStream},
	runtime::Handle,
	select,
	sync::{Semaphore, oneshot, watch},
};
use tracing::{debug, info, warn};

use crate::{
	acceptor::{Access, WsStreamAcceptor},
	ephemeral_subscription::registry::EphemeralSubscriptionRegistry,
	handler::{configure_stream, handle_connection},
};

pub struct WsSubsystem {
	bind_addr: Option<String>,

	admin_bind_addr: Option<String>,

	actual_addr: RwLock<Option<SocketAddr>>,

	admin_actual_addr: RwLock<Option<SocketAddr>>,

	state: AppState,

	running: Arc<AtomicBool>,

	active_connections: Arc<AtomicUsize>,

	shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,

	shutdown_complete_rx: Mutex<Option<oneshot::Receiver<()>>>,

	admin_shutdown_complete_rx: Mutex<Option<oneshot::Receiver<()>>>,

	connection_semaphore: Arc<Semaphore>,

	runtime: Handle,

	registry: Arc<EphemeralSubscriptionRegistry>,

	poll_batch_size: usize,

	ephemeral_subscription_store: Option<Arc<EphemeralSubscriptionStore>>,

	durable: Option<DurableSubscriptionConsumers>,
}

impl WsSubsystem {
	pub fn new(
		bind_addr: Option<String>,
		admin_bind_addr: Option<String>,
		state: AppState,
		runtime: Handle,
		poll_batch_size: usize,
		ephemeral_subscription_store: Option<Arc<EphemeralSubscriptionStore>>,
		durable: Option<DurableSubscriptionConsumers>,
	) -> Result<Self, ValueError> {
		let connections_max = state.connections_max();
		let clock = state.clock().clone();
		let subsystem = Self {
			bind_addr,
			admin_bind_addr,
			actual_addr: RwLock::new(None),
			admin_actual_addr: RwLock::new(None),
			state,
			running: Arc::new(AtomicBool::new(false)),
			active_connections: Arc::new(AtomicUsize::new(0)),
			shutdown_tx: Arc::new(Mutex::new(None)),
			shutdown_complete_rx: Mutex::new(None),
			admin_shutdown_complete_rx: Mutex::new(None),
			connection_semaphore: Arc::new(Semaphore::new(connections_max.connections())),
			runtime,
			registry: Arc::new(EphemeralSubscriptionRegistry::new(clock)),
			poll_batch_size,
			ephemeral_subscription_store,
			durable,
		};

		let (shutdown_tx, shutdown_rx) = watch::channel(false);
		subsystem.spawn_ephemeral_subscription_poller_if_configured(shutdown_rx.clone());
		subsystem.spawn_main_server(shutdown_rx)?;
		*subsystem.shutdown_tx.lock() = Some(shutdown_tx);
		subsystem.spawn_admin_server()?;
		Ok(subsystem)
	}

	pub fn bind_addr(&self) -> Option<&str> {
		self.bind_addr.as_deref()
	}

	pub fn local_addr(&self) -> Option<SocketAddr> {
		*self.actual_addr.read()
	}

	pub fn port(&self) -> Option<u16> {
		self.local_addr().map(|a| a.port())
	}

	pub fn active_connections(&self) -> usize {
		self.active_connections.load(Ordering::SeqCst)
	}

	pub fn admin_local_addr(&self) -> Option<SocketAddr> {
		*self.admin_actual_addr.read()
	}

	pub fn admin_port(&self) -> Option<u16> {
		self.admin_local_addr().map(|a| a.port())
	}

	pub fn acceptor(&self) -> WsStreamAcceptor {
		WsStreamAcceptor::new(
			self.state.clone(),
			self.registry.clone(),
			self.durable.clone(),
			self.connection_semaphore.clone(),
			self.active_connections.clone(),
			self.shutdown_tx.clone(),
			self.runtime.clone(),
		)
	}

	#[inline]
	fn spawn_ephemeral_subscription_poller_if_configured(&self, shutdown_rx: watch::Receiver<bool>) {
		let Some(ref store) = self.ephemeral_subscription_store else {
			return;
		};
		let poller = Arc::new(StoreBackedPoller::new(store.clone(), self.poll_batch_size));
		let registry = self.registry.clone();
		self.runtime.spawn(async move {
			poller.run_loop(registry, shutdown_rx).await;
		});
	}

	fn spawn_main_server(&self, shutdown_rx: watch::Receiver<bool>) -> Result<(), ValueError> {
		let Some(addr) = self.bind_addr.clone() else {
			self.running.store(true, Ordering::SeqCst);
			return Ok(());
		};
		let listener = self.bind_listener(&addr)?;
		let actual_addr = local_addr_or_err(&listener)?;
		*self.actual_addr.write() = Some(actual_addr);
		info!("WebSocket server bound to {}", actual_addr);

		let (complete_tx, complete_rx) = oneshot::channel();
		let running = self.running.clone();
		let state = self.state.clone();
		let registry = self.registry.clone();
		let durable = self.durable.clone();
		let semaphore = self.connection_semaphore.clone();
		let active_connections = self.active_connections.clone();
		let runtime_inner = self.runtime.clone();
		self.runtime.spawn(async move {
			running.store(true, Ordering::SeqCst);
			run_accept_loop(
				listener,
				state,
				registry,
				durable,
				semaphore,
				active_connections,
				shutdown_rx,
				runtime_inner,
				"WebSocket server",
			)
			.await;
			running.store(false, Ordering::SeqCst);
			let _ = complete_tx.send(());
			info!("WebSocket server stopped");
		});
		*self.shutdown_complete_rx.lock() = Some(complete_rx);
		Ok(())
	}

	fn spawn_admin_server(&self) -> Result<(), ValueError> {
		let Some(admin_addr) = self.admin_bind_addr.clone() else {
			return Ok(());
		};
		let listener = self.bind_listener(&admin_addr)?;
		let actual_addr = local_addr_or_err(&listener)?;
		*self.admin_actual_addr.write() = Some(actual_addr);
		info!("WebSocket admin server bound to {}", actual_addr);

		let (admin_complete_tx, admin_complete_rx) = oneshot::channel();
		let admin_config = self.state.config().clone().admin_enabled(true);
		let admin_state = self.state.clone_with_config(admin_config);
		let admin_registry = self.registry.clone();
		let admin_durable = self.durable.clone();
		let admin_semaphore = self.connection_semaphore.clone();
		let admin_active = self.active_connections.clone();
		let admin_shutdown_rx = self.shutdown_tx.lock().as_ref().unwrap().subscribe();
		let runtime_inner = self.runtime.clone();
		self.runtime.spawn(async move {
			run_accept_loop(
				listener,
				admin_state,
				admin_registry,
				admin_durable,
				admin_semaphore,
				admin_active,
				admin_shutdown_rx,
				runtime_inner,
				"WebSocket admin server",
			)
			.await;
			let _ = admin_complete_tx.send(());
			info!("WebSocket admin server stopped");
		});
		*self.admin_shutdown_complete_rx.lock() = Some(admin_complete_rx);
		Ok(())
	}

	#[inline]
	fn bind_listener(&self, addr: &str) -> Result<TcpListener, ValueError> {
		self.runtime.block_on(TcpListener::bind(addr)).map_err(|e| {
			CoreError::SubsystemBindFailed {
				addr: addr.to_string(),
				reason: e.to_string(),
			}
			.into()
		})
	}
}

impl HasVersion for WsSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "WebSocket server subsystem for persistent query connections".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

impl Shutdown for WsSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("ws");
		if let Some(tx) = self.shutdown_tx.lock().take() {
			let _ = tx.send(true);
		}

		let admin_rx = self.admin_shutdown_complete_rx.lock().take();
		if let Some(rx) = admin_rx
			&& let Err(err) = self.runtime.block_on(rx)
		{
			errors.fail("admin server", err);
		}

		let main_rx = self.shutdown_complete_rx.lock().take();
		if let Some(rx) = main_rx
			&& let Err(err) = self.runtime.block_on(rx)
		{
			errors.fail("main server", err);
		}
		self.running.store(false, Ordering::SeqCst);
		errors.finish()
	}
}

impl Subsystem for WsSubsystem {
	fn name(&self) -> &'static str {
		"websocket"
	}

	fn is_running(&self) -> bool {
		self.running.load(Ordering::SeqCst)
	}

	fn health_status(&self) -> HealthStatus {
		if self.running.load(Ordering::SeqCst) {
			let active = self.active_connections.load(Ordering::SeqCst);
			let max = self.state.connections_max().connections();

			if active > max * 90 / 100 {
				HealthStatus::Warning {
					description: format!("High connection count: {}/{}", active, max),
				}
			} else {
				HealthStatus::Healthy
			}
		} else if self.shutdown_tx.lock().is_some() {
			HealthStatus::Warning {
				description: "Starting up".to_string(),
			}
		} else {
			HealthStatus::Failed {
				description: "Not running".to_string(),
			}
		}
	}

	fn as_any(&self) -> &dyn Any {
		self
	}
}

#[inline]
fn local_addr_or_err(listener: &TcpListener) -> Result<SocketAddr, ValueError> {
	listener.local_addr().map_err(|e| {
		CoreError::SubsystemAddressUnavailable {
			reason: e.to_string(),
		}
		.into()
	})
}

#[allow(clippy::too_many_arguments)]
async fn run_accept_loop(
	listener: TcpListener,
	state: AppState,
	registry: Arc<EphemeralSubscriptionRegistry>,
	durable: Option<DurableSubscriptionConsumers>,
	semaphore: Arc<Semaphore>,
	active_connections: Arc<AtomicUsize>,
	mut shutdown_rx: watch::Receiver<bool>,
	runtime: Handle,
	name: &'static str,
) {
	let mut backoff = BACKOFF_MIN;
	loop {
		select! {
			biased;
			result = shutdown_rx.changed() => {
				if result.is_err() || *shutdown_rx.borrow() {
					info!("{} shutting down", name);
					break;
				}
			}
			accept = listener.accept() => {
				match accept {
					Ok(pair) => {
						backoff = BACKOFF_MIN;
						handle_accept_result(
							pair,
							&state,
							&registry,
							&durable,
							&semaphore,
							&active_connections,
							&shutdown_rx,
							&runtime,
						);
					}


					Err(e) => backoff_after_accept_error(&e, &mut backoff, name).await,
				}
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
fn handle_accept_result(
	accept: (TcpStream, SocketAddr),
	state: &AppState,
	registry: &Arc<EphemeralSubscriptionRegistry>,
	durable: &Option<DurableSubscriptionConsumers>,
	semaphore: &Arc<Semaphore>,
	active_connections: &Arc<AtomicUsize>,
	shutdown_rx: &watch::Receiver<bool>,
	runtime: &Handle,
) {
	let (stream, addr) = accept;
	let peer = Some(addr);
	configure_stream(&stream, peer);
	spawn_connection(
		stream,
		peer,
		state,
		registry,
		durable,
		semaphore,
		active_connections,
		shutdown_rx,
		runtime,
		Access::Admin,
	);
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_connection<S>(
	stream: S,
	peer: Option<SocketAddr>,
	state: &AppState,
	registry: &Arc<EphemeralSubscriptionRegistry>,
	durable: &Option<DurableSubscriptionConsumers>,
	semaphore: &Arc<Semaphore>,
	active_connections: &Arc<AtomicUsize>,
	shutdown_rx: &watch::Receiver<bool>,
	runtime: &Handle,
	access: Access,
) where
	S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let Ok(permit) = semaphore.clone().try_acquire_owned() else {
		warn!("Connection limit reached, rejecting {:?}", peer);
		return;
	};
	let conn_state = state.clone();
	let conn_registry = registry.clone();
	let conn_durable = durable.clone();
	let conn_shutdown_rx = shutdown_rx.clone();
	let active = active_connections.clone();
	active.fetch_add(1, Ordering::SeqCst);
	debug!("Accepted connection from {:?}", peer);
	runtime.spawn(async move {
		handle_connection(stream, peer, conn_state, conn_registry, conn_durable, conn_shutdown_rx, access)
			.await;
		active.fetch_sub(1, Ordering::SeqCst);
		drop(permit);
	});
}
