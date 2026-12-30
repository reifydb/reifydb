// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(not(target_arch = "wasm32"))]

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb_runtime::tls::{TlsConfig, install};
use rustls::crypto::{CryptoProvider, ring::default_provider};

#[test]
fn the_host_setting_installs_nothing_and_a_custom_provider_is_installed_as_given() {
	// An opt-out that still installs ring would block a host that installs its own provider later.
	install(TlsConfig::Host);
	assert!(CryptoProvider::get_default().is_none(), "the host setting must leave the process untouched");

	let mut chosen = default_provider();
	chosen.cipher_suites.truncate(1);
	install(TlsConfig::Custom(chosen));

	let installed = CryptoProvider::get_default().expect("the custom provider must be installed");
	assert_eq!(installed.cipher_suites.len(), 1, "the custom provider must be the one installed, not ring");
}
