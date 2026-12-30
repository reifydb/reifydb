// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(not(target_arch = "wasm32"))]

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb_runtime::tls::{TlsConfig, install};
use rustls::crypto::CryptoProvider;

#[test]
fn a_process_without_a_crypto_provider_gets_ring_installed_by_default() {
	// Without the install a build that compiles two providers panics on its first tls connection.
	assert!(CryptoProvider::get_default().is_none(), "this binary must start without a provider");

	install(TlsConfig::default());

	assert!(CryptoProvider::get_default().is_some(), "the default config must leave a provider installed");
}
