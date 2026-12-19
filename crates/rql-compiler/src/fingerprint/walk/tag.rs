// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub const LIT_NUMBER: u8 = 0x01;
pub const LIT_TEXT: u8 = 0x02;
pub const LIT_BOOLEAN: u8 = 0x03;
pub const LIT_TEMPORAL: u8 = 0x04;
pub const LIT_NONE: u8 = 0x05;
pub const LIT_DURATION: u8 = 0x06;

pub const IDENTIFIER: u8 = 0x10;
pub const VARIABLE: u8 = 0x11;
pub const WILDCARD: u8 = 0x12;
pub const ROWNUM: u8 = 0x13;
pub const ENVIRONMENT: u8 = 0x14;
pub const NOP: u8 = 0x15;
pub const SYSTEM_COLUMN: u8 = 0x16;

pub const INFIX: u8 = 0x20;
pub const PREFIX: u8 = 0x21;
pub const BETWEEN: u8 = 0x22;

pub const FILTER: u8 = 0x30;
pub const MAP: u8 = 0x31;
pub const SORT: u8 = 0x32;
pub const TAKE: u8 = 0x33;
pub const SKIP: u8 = 0xBF;
pub const DISTINCT: u8 = 0x34;
pub const CHANGES: u8 = 0x45;
pub const FROM_SOURCE: u8 = 0x35;
pub const FROM_VARIABLE: u8 = 0x36;
pub const FROM_ENVIRONMENT: u8 = 0x37;
pub const FROM_INLINE: u8 = 0x38;
pub const FROM_GENERATOR: u8 = 0x39;
pub const AGGREGATE: u8 = 0x3A;
pub const GATE: u8 = 0x3B;
pub const EXTEND: u8 = 0x3C;
pub const PATCH: u8 = 0x3D;
pub const WINDOW: u8 = 0x3E;
pub const APPLY: u8 = 0x3F;

pub const LIST: u8 = 0x40;
pub const INLINE: u8 = 0x41;
pub const TUPLE: u8 = 0x42;
pub const BLOCK: u8 = 0x43;
pub const SUBQUERY: u8 = 0x44;

pub const INSERT: u8 = 0x50;
pub const UPDATE: u8 = 0x51;
pub const DELETE: u8 = 0x52;
pub const APPEND_VAR: u8 = 0x53;
pub const APPEND_QUERY: u8 = 0x54;

pub const JOIN_INNER: u8 = 0x60;
pub const JOIN_LEFT: u8 = 0x61;
pub const JOIN_NATURAL: u8 = 0x62;
pub const LOOKUP_INNER: u8 = 0x63;
pub const LOOKUP_LEFT: u8 = 0x64;

pub const IF: u8 = 0x70;
pub const FOR: u8 = 0x71;
pub const WHILE: u8 = 0x72;
pub const LOOP: u8 = 0x73;
pub const LET: u8 = 0x74;
pub const BREAK: u8 = 0x75;
pub const CONTINUE: u8 = 0x76;
pub const RETURN: u8 = 0x77;
pub const MATCH: u8 = 0x78;
pub const ASSIGN: u8 = 0x79;

pub const CALL: u8 = 0x80;
pub const CALL_FUNCTION: u8 = 0x81;
pub const CAST: u8 = 0x82;
pub const CLOSURE: u8 = 0x83;
pub const DEF_FUNCTION: u8 = 0x84;
pub const GENERATOR: u8 = 0x85;
pub const STATEMENT_EXPR: u8 = 0x86;

pub const CREATE: u8 = 0x90;
pub const ALTER: u8 = 0x91;
pub const DROP: u8 = 0x92;
pub const DESCRIBE: u8 = 0x93;
pub const GRANT: u8 = 0x94;
pub const REVOKE: u8 = 0x95;
pub const IDENTITY: u8 = 0x96;
pub const REQUIRE: u8 = 0x97;
pub const MIGRATE: u8 = 0x98;
pub const ROLLBACK_MIGRATION: u8 = 0x99;
pub const RUN_TESTS: u8 = 0x9A;
pub const ASSERT: u8 = 0x9B;
pub const DISPATCH: u8 = 0x9C;

pub const OP_ADD: u8 = 0xA0;
pub const OP_SUBTRACT: u8 = 0xA1;
pub const OP_MULTIPLY: u8 = 0xA2;
pub const OP_DIVIDE: u8 = 0xA3;
pub const OP_REM: u8 = 0xA4;
pub const OP_EQUAL: u8 = 0xA5;
pub const OP_NOT_EQUAL: u8 = 0xA6;
pub const OP_LESS_THAN: u8 = 0xA7;
pub const OP_LESS_THAN_EQUAL: u8 = 0xA8;
pub const OP_GREATER_THAN: u8 = 0xA9;
pub const OP_GREATER_THAN_EQUAL: u8 = 0xAA;
pub const OP_AND: u8 = 0xAB;
pub const OP_OR: u8 = 0xAC;
pub const OP_XOR: u8 = 0xAD;
pub const OP_IN: u8 = 0xAE;
pub const OP_NOT_IN: u8 = 0xAF;
pub const OP_CONTAINS: u8 = 0xB0;
pub const OP_AS: u8 = 0xB1;
pub const OP_ASSIGN: u8 = 0xB2;
pub const OP_CALL: u8 = 0xB3;
pub const OP_ACCESS_NAMESPACE: u8 = 0xB4;
pub const OP_ACCESS_TABLE: u8 = 0xB5;
pub const OP_TYPE_ASCRIPTION: u8 = 0xB6;

pub const OP_PREFIX_PLUS: u8 = 0xC0;
pub const OP_PREFIX_NEGATE: u8 = 0xC1;
pub const OP_PREFIX_NOT: u8 = 0xC2;

pub const TAKE_LITERAL: u8 = 0xD0;
pub const TAKE_VARIABLE: u8 = 0xD1;

pub const SKIP_LITERAL: u8 = 0xD2;
pub const SKIP_VARIABLE: u8 = 0xD3;
