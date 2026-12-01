// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::FlowKey;
use crate::interface::catalog::flow::FlowId;

#[test]
fn flow_key_encode_decode() {
	let key = FlowKey {
		flow: FlowId(0x1234),
	};
	let encoded = key.encode();
	let decoded = FlowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.flow, FlowId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn flow_key_order_preserving() {
	let key1 = FlowKey {
		flow: FlowId(1),
	};
	let key2 = FlowKey {
		flow: FlowId(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

use reifydb_codec::key::serializer::KeySerializer;

fn flow_key_legacy_encode(key: &FlowKey) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(FlowKey::TAG as u8).extend_u64(key.flow);
	serializer.to_encoded_key().as_slice().to_vec()
}

#[test]
fn flow_key_matches_legacy_byte_layout() {
	for flow in [0u64, 1, 42, 0x1234, u64::MAX] {
		let key = FlowKey {
			flow: FlowId(flow),
		};
		assert_eq!(flow_key_legacy_encode(&key), key.encode().as_slice().to_vec(), "flow={flow:#x}");
	}
}

use super::{FlowEdgeByFlowKey, FlowEdgeKey};
use crate::interface::catalog::flow::FlowEdgeId;

#[test]
fn test_flow_edge_key_encode_decode() {
	let key = FlowEdgeKey {
		edge: FlowEdgeId(0x1234),
	};
	let encoded = key.encode();
	let decoded = FlowEdgeKey::decode(&encoded).unwrap();
	assert_eq!(decoded.edge, FlowEdgeId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn test_flow_edge_key_order_preserving() {
	let key1 = FlowEdgeKey {
		edge: FlowEdgeId(1),
	};
	let key2 = FlowEdgeKey {
		edge: FlowEdgeId(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

#[test]
fn test_flow_edge_by_flow_key_encode_decode() {
	let key = FlowEdgeByFlowKey {
		flow: FlowId(0x42),
		edge: FlowEdgeId(0x1234),
	};
	let encoded = key.encode();
	let decoded = FlowEdgeByFlowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.flow, FlowId(0x42));
	assert_eq!(decoded.edge, FlowEdgeId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn test_flow_edge_by_flow_key_order_preserving() {
	let key1 = FlowEdgeByFlowKey {
		flow: FlowId(1),
		edge: FlowEdgeId(100),
	};
	let key2 = FlowEdgeByFlowKey {
		flow: FlowId(1),
		edge: FlowEdgeId(200),
	};
	let key3 = FlowEdgeByFlowKey {
		flow: FlowId(2),
		edge: FlowEdgeId(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded2 < encoded1, "edge ordering not preserved within same flow");
	assert!(encoded3 < encoded2, "flow ordering not preserved");
}

fn legacy_encode_edge(key: &FlowEdgeKey) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(FlowEdgeKey::TAG as u8).extend_u64(key.edge);
	serializer.to_encoded_key().as_slice().to_vec()
}

fn legacy_encode_by_flow(key: &FlowEdgeByFlowKey) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(17);
	serializer.extend_u8(FlowEdgeByFlowKey::TAG as u8).extend_u64(key.flow).extend_u64(key.edge);
	serializer.to_encoded_key().as_slice().to_vec()
}

#[test]
fn flow_edge_key_matches_legacy_byte_layout() {
	for edge in [0u64, 1, 42, 0x1234, u64::MAX] {
		let key = FlowEdgeKey {
			edge: FlowEdgeId(edge),
		};
		assert_eq!(legacy_encode_edge(&key), key.encode().as_slice().to_vec(), "edge={edge:#x}");
	}
}

#[test]
fn flow_edge_by_flow_key_matches_legacy_byte_layout() {
	for (flow, edge) in [(0u64, 0u64), (1, 2), (0x42, 0x1234), (u64::MAX, u64::MAX)] {
		let key = FlowEdgeByFlowKey {
			flow: FlowId(flow),
			edge: FlowEdgeId(edge),
		};
		assert_eq!(
			legacy_encode_by_flow(&key),
			key.encode().as_slice().to_vec(),
			"flow={flow:#x} edge={edge:#x}"
		);
	}
}

use super::FlowVersionKey;

#[test]
fn flow_version_key_encode_decode() {
	let key = FlowVersionKey {
		flow: FlowId(0x1234),
	};
	let encoded = key.encode();
	let decoded = FlowVersionKey::decode(&encoded).unwrap();
	assert_eq!(decoded.flow, FlowId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn test_new_and_encoded() {
	let key = FlowVersionKey::new(42u64);
	assert_eq!(key.flow, FlowId(42));

	let encoded = FlowVersionKey::encoded(42u64);
	let decoded = FlowVersionKey::decode(&encoded).unwrap();
	assert_eq!(decoded.flow, FlowId(42));
}

#[test]
fn flow_version_key_order_preserving() {
	let key1 = FlowVersionKey {
		flow: FlowId(1),
	};
	let key2 = FlowVersionKey {
		flow: FlowId(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

fn flow_version_key_legacy_encode(key: &FlowVersionKey) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(FlowVersionKey::TAG as u8).extend_u64(key.flow);
	serializer.to_encoded_key().as_slice().to_vec()
}

#[test]
fn flow_version_key_matches_legacy_byte_layout() {
	for flow in [0u64, 1, 42, 0x1234, u64::MAX] {
		let key = FlowVersionKey {
			flow: FlowId(flow),
		};
		assert_eq!(flow_version_key_legacy_encode(&key), key.encode().as_slice().to_vec(), "flow={flow:#x}");
	}
}
