// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_basic_colors() {
	let s = "Hello".red();
	assert_eq!(format!("{}", s), "\x1b[31mHello\x1b[0m");

	let s = "World".green();
	assert_eq!(format!("{}", s), "\x1b[32mWorld\x1b[0m");
}

#[test]
fn test_bright_colors() {
	let s = "Test".bright_blue();
	assert_eq!(format!("{}", s), "\x1b[94mTest\x1b[0m");
}

#[test]
fn test_styles() {
	let s = "Bold".bold();
	assert_eq!(format!("{}", s), "\x1b[1mBold\x1b[0m");

	let s = "Italic".italic();
	assert_eq!(format!("{}", s), "\x1b[3mItalic\x1b[0m");
}

#[test]
fn test_background() {
	let s = "BG".on_yellow();
	assert_eq!(format!("{}", s), "\x1b[43mBG\x1b[0m");
}

#[test]
fn test_chaining() {
	let s = "Complex".red().bold().underline();
	assert_eq!(format!("{}", s), "\x1b[1m\x1b[4m\x1b[31mComplex\x1b[0m");
}
