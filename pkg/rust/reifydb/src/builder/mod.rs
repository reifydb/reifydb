// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod assemble;
mod config;
mod database;
mod embedded;
mod engine;
mod intercept;
mod options;
mod server;
mod startup;
pub mod traits;

#[cfg(feature = "testing")]
pub use assemble::{build_database, database_builder};
pub use config::{Embedded, EmbeddedRuntimeConfig, Server, ServerRuntimeConfig};
pub use database::DatabaseBuilder;
pub use embedded::EmbeddedBuilder;
pub use engine::{Engine, Memory, Sqlite};
pub use intercept::{InterceptBuilder, WithInterceptorBuilder};
#[cfg(feature = "testing")]
pub use options::DatabaseOptions;
pub use server::ServerBuilder;
pub use traits::WithSubsystem;
