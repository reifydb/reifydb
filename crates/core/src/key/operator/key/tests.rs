// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{OperatorByFlowKey, OperatorKey};
use crate::interface::catalog::flow::{FlowId, OperatorId};

#[test]
fn test_operator_key_encode_decode() {
	let key = OperatorKey {
		operator: OperatorId(0x1234),
	};
	let encoded = key.encode();
	let decoded = OperatorKey::decode(&encoded).unwrap();
	assert_eq!(decoded.operator, OperatorId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn test_operator_key_order_preserving() {
	let key1 = OperatorKey {
		operator: OperatorId(1),
	};
	let key2 = OperatorKey {
		operator: OperatorId(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}

#[test]
fn test_operator_by_flow_key_encode_decode() {
	let key = OperatorByFlowKey {
		flow: FlowId(0x42),
		operator: OperatorId(0x1234),
	};
	let encoded = key.encode();
	let decoded = OperatorByFlowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.flow, FlowId(0x42));
	assert_eq!(decoded.operator, OperatorId(0x1234));
	assert_eq!(key, decoded);
}

#[test]
fn test_operator_by_flow_key_order_preserving() {
	let key1 = OperatorByFlowKey {
		flow: FlowId(1),
		operator: OperatorId(100),
	};
	let key2 = OperatorByFlowKey {
		flow: FlowId(1),
		operator: OperatorId(200),
	};
	let key3 = OperatorByFlowKey {
		flow: FlowId(2),
		operator: OperatorId(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded2 < encoded1, "operator ordering not preserved within same flow");
	assert!(encoded3 < encoded2, "flow ordering not preserved");
}
