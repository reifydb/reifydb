// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::config::RuntimeConfig;

pub enum Embedded {}

pub enum Server {}

pub type EmbeddedRuntimeConfig = RuntimeConfig<Embedded>;

pub type ServerRuntimeConfig = RuntimeConfig<Server>;
