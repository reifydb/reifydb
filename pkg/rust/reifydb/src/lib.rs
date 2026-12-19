// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

mod api;
mod boot;
mod builder;
mod context;
mod database;
#[cfg(feature = "sub_flow")]
mod durable_consume;
#[cfg(feature = "sub_flow")]
mod ephemeral_subscribe;
pub mod event;
mod health;
pub mod progress;
mod session;
#[cfg(feature = "sub_flow")]
mod settle;
pub mod subsystem;
pub mod system;
pub mod vendor;

pub use api::{
	migration::{Migration, MigrationSource, MigrationStatement},
	*,
};
pub use builder::{
	DatabaseBuilder, EmbeddedBuilder, Engine, InterceptBuilder, Memory, ServerBuilder, Sqlite,
	WithInterceptorBuilder, WithSubsystem,
};
pub use context::{RuntimeProvider, SyncContext, SystemContext};
pub use database::Database;
pub use health::HealthMonitor;
pub use reifydb_allocator as allocator;
pub use reifydb_auth as auth;
pub use reifydb_auth::error::AuthError;
pub use reifydb_catalog as catalog;
pub use reifydb_catalog::error::CatalogError;
pub use reifydb_codec as codec;
pub use reifydb_codec::frame::{
	Frame,
	extract::FrameError,
	from_frame::{FromFrame, FromFrameError},
	row::{FrameRow, FrameRows},
};
pub use reifydb_core as core;
#[cfg(feature = "sub_server")]
pub use reifydb_core::actors::server::Operation;
pub use reifydb_core::{
	error::CoreError,
	event::EventBus,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		ephemeral_subscription::HydrationConfig,
	},
};
pub use reifydb_derive as derive;
pub use reifydb_derive::FromFrame;
pub use reifydb_engine as engine;
pub use reifydb_engine::error::EngineError;
pub use reifydb_export as export;
pub use reifydb_export::{
	error::ExportError,
	options::{ExportOptions, ObjectKind},
};
pub use reifydb_extension as extension;
pub use reifydb_extension::error::ExtensionError;
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::error::FlowAsyncError;
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::operator::state::{immutable, seal};
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::operator::{BoxedHostOperator, HostOperator};
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::window;
pub use reifydb_macro as r#macro;
pub use reifydb_policy as policy;
pub use reifydb_policy::error::PolicyError;
pub use reifydb_profiler as profiler;
pub use reifydb_remote_proxy as remote_proxy;
#[cfg(feature = "column")]
pub use reifydb_store_column as column;
#[cfg(feature = "column")]
pub use reifydb_store_column::error::StoreColumnError;
#[cfg(feature = "column")]
pub use vortex_array;
pub mod routine {
	pub use reifydb_routine::{function, procedure};
	pub use reifydb_routine_abi as abi;
}
pub use reifydb_routine::{function, procedure};
pub mod rql {
	pub use reifydb_rql_compiler as compiler;
	pub use reifydb_rql_evaluate as evaluate;
	pub use reifydb_rql_expression as expression;
	pub use reifydb_rql_graphql as graphql;
	pub use reifydb_rql_plan as plan;
	pub use reifydb_rql_syntax as syntax;
}
pub use reifydb_rql_compiler::error::RqlError;
pub use reifydb_runtime as runtime;
pub use reifydb_runtime::{
	Runtime, RuntimeConfig, RuntimeHandle,
	actor::{
		mailbox::ActorRef,
		system::{ActorSpawner, ActorSystem},
	},
	context::clock::{Clock, MockClock},
	pool::PoolConfig,
};
pub use reifydb_sdk as sdk;
pub use reifydb_sdk::error::SdkError;
pub use reifydb_sqlite as sqlite;
pub use reifydb_sqlite::{SqliteConfig, error::SqliteError};
pub use reifydb_store_commit::store::CommitStore;
pub use reifydb_store_multi as multi_storage;
pub use reifydb_store_operator::error::StoreOperatorError;
pub use reifydb_store_single as single_storage;
pub mod store {
	pub mod operator {
		pub use reifydb_store_operator::config::{BufferLimits, BufferedDiskConfig, MemoryOnlyConfig};
	}
}
pub mod sub {
	#[cfg(feature = "sub_flow")]
	pub use reifydb_flow as flow;
	pub use reifydb_sub_api as api;
}
#[cfg(feature = "sub_console")]
pub use reifydb_sub_console as sub_console;
pub use reifydb_sub_core as sub_core;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_flow as sub_flow;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_flow::error::SubFlowError;
pub use reifydb_sub_metrics as sub_metrics;
#[cfg(feature = "sub_server")]
pub use reifydb_sub_server as sub_server;
#[cfg(feature = "sub_server")]
pub use reifydb_sub_server::interceptor::{
	Protocol, RequestContext, RequestInterceptor, RequestInterceptorChain, RequestMetadata, ResponseContext,
};
#[cfg(feature = "sub_server_grpc")]
pub use reifydb_sub_server_grpc as sub_server_grpc;
#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
pub use reifydb_sub_server_grpc::error::SubServerGrpcError;
#[cfg(feature = "sub_server_http")]
pub use reifydb_sub_server_http as sub_server_http;
#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
pub use reifydb_sub_server_http::error::SubServerHttpError;
#[cfg(feature = "sub_server_otel")]
pub use reifydb_sub_server_otel as sub_server_otel;
#[cfg(feature = "sub_server_ws")]
pub use reifydb_sub_server_ws as sub_server_ws;
#[cfg(feature = "column")]
pub use reifydb_sub_store as sub_store;
#[cfg(feature = "column")]
pub use reifydb_sub_store::column::error::SubStoreError;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_subscription_durable as sub_subscription_durable;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_subscription_ephemeral as sub_subscription_ephemeral;
#[cfg(not(reifydb_single_threaded))]
pub use reifydb_sub_task as sub_task;
#[cfg(feature = "sub_tracing")]
pub use reifydb_sub_tracing as sub_tracing;
pub use reifydb_subscription as subscription;
pub use reifydb_wal as wal;
pub use reifydb_wal::{error::WalError, sync::WalMode};
#[cfg(feature = "testing")]
pub mod testing {
	//! Test-only surface behind the `testing` feature. [`sdk`] here is `reifydb-testing-sdk`, a
	//! crate kept separate from the production `reifydb::sdk` so the harness is not a dependency
	//! of every production build.

	pub mod db;

	pub use reifydb_testing::*;
	pub use reifydb_testing_chaos as chaos;
	pub use reifydb_testing_flow as flow;
	pub use reifydb_testing_sdk as sdk;
}
#[cfg(feature = "sub_flow")]
pub use durable_consume::{DurableAcknowledge, DurableConsumeOptions, DurableConsumer, DurableMark, DurableRecord};
#[cfg(feature = "sub_flow")]
pub use ephemeral_subscribe::EphemeralSubscription;
pub use reifydb_transaction as transaction;
pub use reifydb_transaction::{
	error::TransactionError, multi::transaction::MultiTransaction, single::SingleTransaction,
};
pub use reifydb_value as value;
pub use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		identity::IdentityId,
		iso::{IsoDate, IsoDateTime, IsoDuration, IsoTime},
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		try_from::{FromValueError, TryFromValue, TryFromValueCoerce},
		value_type::ValueType,
	},
};
#[cfg(feature = "sub_flow")]
pub use settle::CaughtUp;
#[cfg(all(feature = "sub_flow", reifydb_dst))]
pub use settle::{SettleBudget, Settled};
pub mod test;
pub use session::{AsyncSession, Session};
