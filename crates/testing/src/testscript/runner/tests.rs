// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[derive(Default)]
struct HookRunner {
	start_script_count: usize,
	end_script_count: usize,
	start_block_count: usize,
	end_block_count: usize,
	start_command_count: usize,
	end_command_count: usize,
}

impl Runner for HookRunner {
	fn run(&mut self, _: &Command) -> Result<String, Box<dyn Error>> {
		Ok(String::new())
	}

	fn start_script(&mut self) -> Result<(), Box<dyn Error>> {
		self.start_script_count += 1;
		Ok(())
	}

	fn end_script(&mut self) -> Result<(), Box<dyn Error>> {
		self.end_script_count += 1;
		Ok(())
	}

	fn start_block(&mut self) -> Result<String, Box<dyn Error>> {
		self.start_block_count += 1;
		Ok(String::new())
	}

	fn end_block(&mut self) -> Result<String, Box<dyn Error>> {
		self.end_block_count += 1;
		Ok(String::new())
	}

	fn start_command(&mut self, _: &Command) -> Result<String, Box<dyn Error>> {
		self.start_command_count += 1;
		Ok(String::new())
	}

	fn end_command(&mut self, _: &Command) -> Result<String, Box<dyn Error>> {
		self.end_command_count += 1;
		Ok(String::new())
	}
}

#[test]
fn hooks() {
	let mut runner = HookRunner::default();
	generate(
		&mut runner,
		r#"
command
---

command
command
---
"#,
	)
	.unwrap();

	assert_eq!(runner.start_script_count, 1);
	assert_eq!(runner.end_script_count, 1);
	assert_eq!(runner.start_block_count, 2);
	assert_eq!(runner.end_block_count, 2);
	assert_eq!(runner.start_command_count, 3);
	assert_eq!(runner.end_command_count, 3);
}
