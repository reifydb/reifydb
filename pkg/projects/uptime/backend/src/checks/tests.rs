// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use super::ip_is_public;

#[test]
fn private_and_special_ranges_are_not_public() {
	// SSRF guard: every one of these must be rejected for hosted
	// deployments, where checks run from inside the infrastructure.
	let blocked = [
		IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
		IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3)),
		IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1)),
		IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
		IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
		IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
		IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)),
		IpAddr::V6(Ipv6Addr::LOCALHOST),
		IpAddr::V6("fc00::1".parse().unwrap()),
		IpAddr::V6("fe80::1".parse().unwrap()),
	];
	for ip in blocked {
		assert!(!ip_is_public(&ip), "{ip} must not be considered public");
	}
}

#[test]
fn public_addresses_are_allowed() {
	let allowed = [
		IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)),
		IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
		IpAddr::V6("2606:4700:4700::1111".parse().unwrap()),
	];
	for ip in allowed {
		assert!(ip_is_public(&ip), "{ip} must be considered public");
	}
}
