// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn test_config() -> GithubConfig {
	GithubConfig {
		client_id: "Iv1.abc123".to_string(),
		client_secret: "super-secret-value".to_string(),
		redirect_uri: "http://localhost:8080/auth/github/callback?next=/dashboard".to_string(),
	}
}

#[test]
fn test_authorize_url_encodes_redirect_uri() {
	let url = build_authorize_url(&test_config(), "abc123");

	assert!(url.starts_with("https://github.com/login/oauth/authorize?"));
	assert!(url.contains(
		"redirect_uri=http%3A%2F%2Flocalhost%3A8080%2Fauth%2Fgithub%2Fcallback%3Fnext%3D%2Fdashboard"
	));
	assert!(!url.contains("callback?next"));
}

#[test]
fn test_authorize_url_contains_client_id_and_state() {
	let url = build_authorize_url(&test_config(), "state-nonce-42");

	assert!(url.contains("client_id=Iv1%2Eabc123"));
	assert!(url.contains("state=state%2Dnonce%2D42"));
}

#[test]
fn test_authorize_url_never_leaks_client_secret() {
	let url = build_authorize_url(&test_config(), "abc123");
	assert!(!url.contains("secret"));
}

#[test]
fn test_debug_redacts_client_secret() {
	let rendered = format!("{:?}", test_config());
	assert!(rendered.contains("<redacted>"));
	assert!(!rendered.contains("super-secret-value"));
}
