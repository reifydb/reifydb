// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	io,
	net::SocketAddr,
	pin::Pin,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	task::{Context, Poll},
};

use futures_util::{Stream, stream::unfold};
use reifydb_model::{
	error::CoreError,
	interface::version::{ComponentType, HasVersion, SystemVersion},
};
use reifydb_runtime::{
	shutdown::{Shutdown, ShutdownErrors},
	sync::{mutex::Mutex, rwlock::RwLock},
};
use reifydb_sub_api::subsystem::{HealthStatus, Subsystem};
use reifydb_sub_server::{accept::accept_admitted, state::AppState};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_sub_subscription_ephemeral::{poller::StoreBackedPoller, store::EphemeralSubscriptionStore};
use reifydb_value::{error::ValueError, value::duration::Duration};
use tokio::{
	io::{AsyncRead, AsyncWrite, ReadBuf},
	net::{TcpListener, TcpStream},
	runtime::Handle,
	sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
};
use tonic::transport::{Error as TonicError, Server, server::Connected};
use tracing::info;

use crate::{
	ephemeral_subscription::EphemeralSubscriptionRegistry, generated::reify_db_server::ReifyDbServer,
	server_state::GrpcServerState, service::ReifyDbService,
};

pub struct GrpcSubsystem {
	bind_addr: Option<String>,
	admin_bind_addr: Option<String>,
	actual_addr: RwLock<Option<SocketAddr>>,
	admin_actual_addr: RwLock<Option<SocketAddr>>,
	state: AppState,
	running: Arc<AtomicBool>,
	shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
	shutdown_complete_rx: Mutex<Option<oneshot::Receiver<Result<(), TonicError>>>>,
	admin_shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
	admin_shutdown_complete_rx: Mutex<Option<oneshot::Receiver<Result<(), TonicError>>>>,
	connection_semaphore: Arc<Semaphore>,
	handle: Handle,
	poll_batch_size: usize,
	registry: Mutex<Option<Arc<EphemeralSubscriptionRegistry>>>,
	ephemeral_subscription_shutdown_tx: Mutex<Option<watch::Sender<bool>>>,
	poller_stop_tx: Mutex<Option<watch::Sender<bool>>>,
	ephemeral_subscription_store: Option<Arc<EphemeralSubscriptionStore>>,
	durable: Option<DurableSubscriptionConsumers>,
}

impl GrpcSubsystem {
	pub fn new(
		bind_addr: Option<String>,
		admin_bind_addr: Option<String>,
		state: AppState,
		handle: Handle,
		poll_batch_size: usize,
		ephemeral_subscription_store: Option<Arc<EphemeralSubscriptionStore>>,
		durable: Option<DurableSubscriptionConsumers>,
	) -> Result<Self, ValueError> {
		let connection_semaphore = Arc::new(Semaphore::new(state.connections_max().connections()));
		let subsystem = Self {
			bind_addr,
			admin_bind_addr,
			actual_addr: RwLock::new(None),
			admin_actual_addr: RwLock::new(None),
			state,
			running: Arc::new(AtomicBool::new(false)),
			shutdown_tx: Mutex::new(None),
			shutdown_complete_rx: Mutex::new(None),
			admin_shutdown_tx: Mutex::new(None),
			admin_shutdown_complete_rx: Mutex::new(None),
			connection_semaphore,
			handle,
			poll_batch_size,
			registry: Mutex::new(None),
			ephemeral_subscription_shutdown_tx: Mutex::new(None),
			poller_stop_tx: Mutex::new(None),
			ephemeral_subscription_store,
			durable,
		};

		let registry = subsystem.init_ephemeral_subscription_registry();
		let sub_shutdown_rx = subsystem.create_ephemeral_subscription_shutdown_channel();
		let (poller_stop_tx, poller_stop_rx) = watch::channel(false);
		subsystem.spawn_ephemeral_subscription_poller_if_configured(registry.clone(), poller_stop_rx);
		subsystem.spawn_main_server(registry, sub_shutdown_rx, poller_stop_tx)?;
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

	pub fn admin_local_addr(&self) -> Option<SocketAddr> {
		*self.admin_actual_addr.read()
	}

	pub fn admin_port(&self) -> Option<u16> {
		self.admin_local_addr().map(|a| a.port())
	}

	#[inline]
	fn init_ephemeral_subscription_registry(&self) -> Arc<EphemeralSubscriptionRegistry> {
		let registry = Arc::new(EphemeralSubscriptionRegistry::new(self.state.clock().clone()));
		*self.registry.lock() = Some(registry.clone());
		registry
	}

	#[inline]
	fn create_ephemeral_subscription_shutdown_channel(&self) -> watch::Receiver<bool> {
		let (sub_shutdown_tx, sub_shutdown_rx) = watch::channel(false);
		*self.ephemeral_subscription_shutdown_tx.lock() = Some(sub_shutdown_tx);
		sub_shutdown_rx
	}

	#[inline]
	fn spawn_ephemeral_subscription_poller_if_configured(
		&self,
		registry: Arc<EphemeralSubscriptionRegistry>,
		poller_stop_rx: watch::Receiver<bool>,
	) {
		let Some(ref store) = self.ephemeral_subscription_store else {
			return;
		};
		let poller = Arc::new(StoreBackedPoller::new(store.clone(), self.poll_batch_size));
		self.handle.spawn(async move {
			poller.run_loop(registry, poller_stop_rx).await;
		});
	}

	fn spawn_main_server(
		&self,
		registry: Arc<EphemeralSubscriptionRegistry>,
		sub_shutdown_rx: watch::Receiver<bool>,
		poller_stop_tx: watch::Sender<bool>,
	) -> Result<(), ValueError> {
		let Some(addr) = self.bind_addr.clone() else {
			self.running.store(true, Ordering::SeqCst);
			*self.poller_stop_tx.lock() = Some(poller_stop_tx);
			return Ok(());
		};
		let listener = self.bind_listener(&addr)?;
		let actual_addr = local_addr_or_err(&listener)?;
		*self.actual_addr.write() = Some(actual_addr);
		info!("gRPC server bound to {}", actual_addr);

		let (shutdown_tx, shutdown_rx) = oneshot::channel();
		let (complete_tx, complete_rx) = oneshot::channel();
		let state = self.state.clone();
		let semaphore = self.connection_semaphore.clone();
		let running = self.running.clone();
		let durable = self.durable.clone();
		let keepalive = Keepalive::from_state(&state);
		self.handle.spawn(async move {
			running.store(true, Ordering::SeqCst);
			let server_state = GrpcServerState::new(state);
			let service = ReifyDbService::new(server_state, false, registry, durable, sub_shutdown_rx);
			let served =
				serve_grpc(listener, service, semaphore, shutdown_rx, keepalive, "gRPC server").await;
			let _ = poller_stop_tx.send(true);
			running.store(false, Ordering::SeqCst);
			let _ = complete_tx.send(served);
			info!("gRPC server stopped");
		});
		*self.shutdown_tx.lock() = Some(shutdown_tx);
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
		info!("gRPC admin server bound to {}", actual_addr);

		let (admin_shutdown_tx, admin_shutdown_rx) = oneshot::channel();
		let (admin_complete_tx, admin_complete_rx) = oneshot::channel();
		let admin_server_state = GrpcServerState::new(self.state.clone());
		let keepalive = Keepalive::from_state(&self.state);
		let admin_registry = self.registry.lock().as_ref().unwrap().clone();
		let admin_sub_shutdown_rx =
			self.ephemeral_subscription_shutdown_tx.lock().as_ref().unwrap().subscribe();
		let semaphore = self.connection_semaphore.clone();
		let admin_durable = self.durable.clone();
		self.handle.spawn(async move {
			let admin_service = ReifyDbService::new(
				admin_server_state,
				true,
				admin_registry,
				admin_durable,
				admin_sub_shutdown_rx,
			);
			let served = serve_grpc(
				listener,
				admin_service,
				semaphore,
				admin_shutdown_rx,
				keepalive,
				"gRPC admin server",
			)
			.await;
			let _ = admin_complete_tx.send(served);
			info!("gRPC admin server stopped");
		});
		*self.admin_shutdown_tx.lock() = Some(admin_shutdown_tx);
		*self.admin_shutdown_complete_rx.lock() = Some(admin_complete_rx);
		Ok(())
	}

	#[inline]
	fn bind_listener(&self, addr: &str) -> Result<TcpListener, ValueError> {
		self.handle.block_on(TcpListener::bind(addr)).map_err(|e| {
			CoreError::SubsystemBindFailed {
				addr: addr.to_string(),
				reason: e.to_string(),
			}
			.into()
		})
	}
}

impl HasVersion for GrpcSubsystem {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "gRPC server subsystem for query and command handling".to_string(),
			r#type: ComponentType::Subsystem,
		}
	}
}

impl Shutdown for GrpcSubsystem {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("grpc");
		self.close_registry();
		self.signal_ephemeral_subscription_and_poller_stop();
		self.shutdown_admin_server_and_wait(&mut errors);
		self.shutdown_main_server_and_wait(&mut errors);
		self.running.store(false, Ordering::SeqCst);
		errors.finish()
	}
}

impl GrpcSubsystem {
	#[inline]
	fn close_registry(&self) {
		if let Some(registry) = self.registry.lock().take() {
			registry.close_all();
		}
	}

	#[inline]
	fn signal_ephemeral_subscription_and_poller_stop(&self) {
		if let Some(tx) = self.ephemeral_subscription_shutdown_tx.lock().take() {
			let _ = tx.send(true);
		}
		if let Some(tx) = self.poller_stop_tx.lock().take() {
			let _ = tx.send(true);
		}
	}

	#[inline]
	fn shutdown_admin_server_and_wait(&self, errors: &mut ShutdownErrors) {
		let admin_tx = self.admin_shutdown_tx.lock().take();
		if let Some(tx) = admin_tx {
			let _ = tx.send(());
		}
		let admin_rx = self.admin_shutdown_complete_rx.lock().take();
		if let Some(rx) = admin_rx {
			match self.handle.block_on(rx) {
				Ok(Ok(())) => {}
				Ok(Err(err)) => errors.fail("admin server", err),
				Err(err) => errors.fail("admin server", err),
			}
		}
	}

	#[inline]
	fn shutdown_main_server_and_wait(&self, errors: &mut ShutdownErrors) {
		let main_tx = self.shutdown_tx.lock().take();
		if let Some(tx) = main_tx {
			let _ = tx.send(());
		}
		let main_rx = self.shutdown_complete_rx.lock().take();
		if let Some(rx) = main_rx {
			match self.handle.block_on(rx) {
				Ok(Ok(())) => {}
				Ok(Err(err)) => errors.fail("main server", err),
				Err(err) => errors.fail("main server", err),
			}
		}
	}
}

impl Subsystem for GrpcSubsystem {
	fn name(&self) -> &'static str {
		"grpc"
	}

	fn is_running(&self) -> bool {
		self.running.load(Ordering::SeqCst)
	}

	fn health_status(&self) -> HealthStatus {
		if self.running.load(Ordering::SeqCst) {
			HealthStatus::Healthy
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

#[derive(Clone, Copy)]
struct Keepalive {
	interval: Duration,
	timeout: Duration,
}

impl Keepalive {
	fn from_state(state: &AppState) -> Self {
		Self {
			interval: state.keepalive_interval(),
			timeout: state.keepalive_timeout(),
		}
	}
}

async fn serve_grpc(
	listener: TcpListener,
	service: ReifyDbService,
	semaphore: Arc<Semaphore>,
	shutdown_rx: oneshot::Receiver<()>,
	keepalive: Keepalive,
	name: &'static str,
) -> Result<(), TonicError> {
	let incoming = limited_incoming(listener, semaphore, name);
	Server::builder()
		.http2_keepalive_interval(Some(keepalive.interval.to_std()))
		.http2_keepalive_timeout(Some(keepalive.timeout.to_std()))
		.add_service(ReifyDbServer::new(service))
		.serve_with_incoming_shutdown(incoming, async {
			shutdown_rx.await.ok();
			info!("{} received shutdown signal", name);
		})
		.await
}

pub fn limited_incoming(
	listener: TcpListener,
	semaphore: Arc<Semaphore>,
	name: &'static str,
) -> impl Stream<Item = io::Result<PermittedConn>> {
	unfold((listener, semaphore, name), |(listener, semaphore, name)| async move {
		let (stream, permit, _peer) = accept_admitted(&listener, &semaphore, name).await;
		let conn = PermittedConn {
			inner: stream,
			_permit: permit,
		};
		Some((Ok(conn), (listener, semaphore, name)))
	})
}

pub struct PermittedConn {
	inner: TcpStream,
	_permit: OwnedSemaphorePermit,
}

impl Connected for PermittedConn {
	type ConnectInfo = <TcpStream as Connected>::ConnectInfo;

	fn connect_info(&self) -> Self::ConnectInfo {
		self.inner.connect_info()
	}
}

impl AsyncRead for PermittedConn {
	fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for PermittedConn {
	fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.inner).poll_write(cx, buf)
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_shutdown(cx)
	}

	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
	}

	fn is_write_vectored(&self) -> bool {
		self.inner.is_write_vectored()
	}
}
