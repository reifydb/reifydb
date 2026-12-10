// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rustls::crypto::{CryptoProvider, ring::default_provider};

#[derive(Debug, Clone, Default)]
pub enum TlsConfig {
	#[default]
	Ring,
	Custom(CryptoProvider),
	Host,
}

pub fn install(config: TlsConfig) {
	if CryptoProvider::get_default().is_some() {
		return;
	}
	let provider = match config {
		TlsConfig::Ring => default_provider(),
		TlsConfig::Custom(provider) => provider,
		TlsConfig::Host => return,
	};
	let _lost_the_race_to_another_installer = provider.install_default();
}
