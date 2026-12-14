// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod client;
pub mod generated;

pub use client::{
	GrpcChange, GrpcClient, GrpcClientOptions, GrpcEphemeralSubscription, RawChangePayload,
	durable_consume::GrpcDurableConsumer,
};
