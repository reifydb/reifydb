// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	io,
	net::SocketAddr,
	pin::Pin,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
	task::{Context, Poll},
	time::Duration as StdDuration,
};

use axum::{
	Router,
	extract::{ConnectInfo, Request, connect_info::Connected},
	http::StatusCode,
	middleware::{Next, from_fn},
	response::Response,
	serve,
	serve::{IncomingStream, Listener},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::value::duration::Duration;
use tokio::{
	io::{AsyncRead, AsyncWrite, ReadBuf},
	net::TcpListener,
	sync::{Semaphore, oneshot},
	time::{Instant, Sleep, sleep},
};
use tower_http::timeout::RequestBodyTimeoutLayer;
use tracing::info;

use crate::accept::{PermittedStream, accept_admitted};

pub async fn serve_http(listener: LimitedListener, app: Router, shutdown: oneshot::Receiver<()>) -> io::Result<()> {
	let max = listener.client_wait_max.to_std();
	let name = listener.name;
	let app = app.layer(RequestBodyTimeoutLayer::new(max)).layer(from_fn(watch_request));
	serve(listener, app.into_make_service_with_connect_info::<ClientWait>())
		.with_graceful_shutdown(async move {
			shutdown.await.ok();
			info!("{name} received shutdown signal");
		})
		.await
}

pub struct LimitedListener {
	pub listener: TcpListener,
	pub semaphore: Arc<Semaphore>,
	pub client_wait_max: Duration,
	pub name: &'static str,
}

impl Listener for LimitedListener {
	type Io = TimedStream;
	type Addr = SocketAddr;

	async fn accept(&mut self) -> (Self::Io, Self::Addr) {
		let (stream, permit, peer) = accept_admitted(&self.listener, &self.semaphore, self.name).await;
		let wait = ClientWait::new(self.client_wait_max);
		let read = Box::pin(sleep(wait.0.max));
		let stream = TimedStream {
			inner: PermittedStream::new(stream, permit),
			wait,
			read,
			write: None,
		};
		(stream, peer)
	}

	fn local_addr(&self) -> io::Result<Self::Addr> {
		self.listener.local_addr()
	}
}

#[derive(Clone)]
struct ClientWait(Arc<WaitState>);

struct WaitState {
	max: StdDuration,
	answering: AtomicUsize,
	since: Mutex<Instant>,
	upgraded: AtomicBool,
}

impl ClientWait {
	fn new(max: Duration) -> Self {
		Self(Arc::new(WaitState {
			max: max.to_std(),
			answering: AtomicUsize::new(0),
			since: Mutex::new(Instant::now()),
			upgraded: AtomicBool::new(false),
		}))
	}

	fn answering(&self) -> Answering {
		self.0.answering.fetch_add(1, Ordering::SeqCst);
		Answering(self.clone())
	}

	fn progressed(&self) {
		*self.0.since.lock() = Instant::now();
	}

	fn upgraded(&self) {
		self.0.upgraded.store(true, Ordering::SeqCst);
	}

	fn deadline(&self) -> Option<Instant> {
		if self.0.upgraded.load(Ordering::SeqCst) {
			return None;
		}
		let since = match self.0.answering.load(Ordering::SeqCst) {
			0 => *self.0.since.lock(),
			_ => Instant::now(),
		};
		Some(since + self.0.max)
	}
}

impl Connected<IncomingStream<'_, LimitedListener>> for ClientWait {
	fn connect_info(stream: IncomingStream<'_, LimitedListener>) -> Self {
		stream.io().wait.clone()
	}
}

struct Answering(ClientWait);

impl Drop for Answering {
	fn drop(&mut self) {
		self.0.progressed();
		self.0.0.answering.fetch_sub(1, Ordering::SeqCst);
	}
}

async fn watch_request(ConnectInfo(wait): ConnectInfo<ClientWait>, request: Request, next: Next) -> Response {
	let answering = wait.answering();
	let response = next.run(request).await;
	if response.status() == StatusCode::SWITCHING_PROTOCOLS {
		wait.upgraded();
	}
	drop(answering);
	response
}

pub struct TimedStream {
	inner: PermittedStream,
	wait: ClientWait,
	read: Pin<Box<Sleep>>,
	write: Option<Pin<Box<Sleep>>>,
}

impl AsyncRead for TimedStream {
	fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
		let this = self.get_mut();
		if let Poll::Ready(read) = Pin::new(&mut this.inner).poll_read(cx, buf) {
			return Poll::Ready(read);
		}
		while this.read.as_mut().poll(cx).is_ready() {
			match this.wait.deadline() {
				None => break,
				Some(deadline) if deadline <= Instant::now() => {
					return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
				}
				Some(deadline) => this.read.as_mut().reset(deadline),
			}
		}
		Poll::Pending
	}
}

impl AsyncWrite for TimedStream {
	fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
		self.poll_write_vectored(cx, &[io::IoSlice::new(buf)])
	}

	fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.get_mut().inner).poll_flush(cx)
	}

	fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
	}

	fn poll_write_vectored(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		let this = self.get_mut();
		if let Poll::Ready(written) = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs) {
			this.write = None;
			this.wait.progressed();
			return Poll::Ready(written);
		}
		let max = this.wait.0.max;
		let stuck = this.write.get_or_insert_with(|| Box::pin(sleep(max))).as_mut().poll(cx).is_ready();
		match stuck && this.wait.deadline().is_some() {
			true => Poll::Ready(Err(io::ErrorKind::TimedOut.into())),
			false => Poll::Pending,
		}
	}

	fn is_write_vectored(&self) -> bool {
		self.inner.is_write_vectored()
	}
}
