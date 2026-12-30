// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(not(target_arch = "wasm32"))]

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb_runtime::tls::{TlsConfig, install};
use rustls::crypto::{CryptoProvider, ring::default_provider};

#[test]
fn a_provider_the_host_installed_first_is_never_replaced() {
	// A host that chose its own provider must keep it, otherwise the database silently changes its tls stack.
	let mut chosen = default_provider();
	chosen.cipher_suites.truncate(1);
	chosen.install_default().expect("the host installs its provider first");

	install(TlsConfig::Ring);

	let installed = CryptoProvider::get_default().expect("a provider is installed");
	assert_eq!(installed.cipher_suites.len(), 1, "the host provider must still be the process default");
}
