// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_ascii() {
	assert_eq!("Hello".width(), 5);
	assert_eq!("Hello, World!".width(), 13);
	assert_eq!("".width(), 0);
}

#[test]
fn test_cjk() {
	assert_eq!("你好".width(), 4);
	assert_eq!("こんにちは".width(), 10);
	assert_eq!("안녕하세요".width(), 10);
}

#[test]
fn test_mixed() {
	assert_eq!("Hello 世界".width(), 10);
}

#[test]
fn test_control_chars() {
	assert_eq!("\x00\x01\x02".width(), 0);
	assert_eq!("Hello\nWorld".width(), 10);
	assert_eq!("Hello\tWorld".width(), 10);
}

#[test]
fn test_combining_marks() {
	assert_eq!("e\u{0301}".width(), 1);
	assert_eq!("a\u{0303}".width(), 1);
}

#[test]
fn test_emoji() {
	assert_eq!("🚀".width(), 2);
	assert_eq!("😀".width(), 2);
	assert_eq!("🎉".width(), 2);
	assert_eq!("Unicode: 🚀 ñ é ü".width(), 17);
}
