// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn process_io_reads_every_field_including_cancelled_writes() {
	let content = "rchar: 16878\nwchar: 42\nsyscr: 22\nsyscw: 3\nread_bytes: 4096\nwrite_bytes: 8192\ncancelled_write_bytes: 512\n";
	assert_eq!(
		parse_process_io(content),
		ProcessIo {
			rchar: 16878,
			wchar: 42,
			read_bytes: 4096,
			write_bytes: 8192,
			cancelled_write_bytes: 512,
			read_syscalls: 22,
			write_syscalls: 3,
		}
	);
}

#[test]
fn a_missing_io_field_reads_zero_rather_than_dropping_the_row() {
	let io = parse_process_io("rchar: 5\nwchar: 7\n");
	assert_eq!(io.rchar, 5);
	assert_eq!(io.cancelled_write_bytes, 0);
}

#[test]
fn status_fields_convert_from_kilobytes_to_bytes() {
	let content = "VmSize:\t    9464 kB\nVmHWM:\t    2604 kB\nVmRSS:\t    2604 kB\nRssAnon:\t     168 kB\nRssFile:\t    2436 kB\nRssShmem:\t       0 kB\nVmData:\t     100 kB\nVmSwap:\t       8 kB\nThreads:\t7\nvoluntary_ctxt_switches:\t11\nnonvoluntary_ctxt_switches:\t2\n";
	let status = parse_process_status(content);
	assert_eq!(status.rss_total, 2604 * 1024);
	assert_eq!(status.vm_swap, 8 * 1024);
	assert_eq!(status.vm_high_water_mark, 2604 * 1024);
	assert_eq!(status.threads, 7);
	assert_eq!(status.voluntary_context_switches, 11);
	assert_eq!(status.involuntary_context_switches, 2);
}

#[test]
fn smaps_rollup_absence_is_none_not_zero() {
	assert_eq!(
		parse_smaps_rollup(""),
		SmapsRollup {
			pss: None,
			private_dirty: None,
			private_clean: None
		}
	);
	let rollup = parse_smaps_rollup("Pss:  100 kB\nPrivate_Dirty:  40 kB\nPrivate_Clean:  8 kB\n");
	assert_eq!(rollup.pss, Some(100 * 1024));
}

#[test]
fn stat_fields_are_indexed_after_a_comm_containing_spaces_and_parens() {
	let content = "152573 (weird ) name) R 152550 152573 152550 0 -1 4194304 470 0 13 0 21 34 0 0 20 0 1 0 1674218";
	assert_eq!(
		parse_process_stat(content),
		Some(ProcessStat {
			minor_faults: 470,
			major_faults: 13,
			user_ticks: 21,
			system_ticks: 34,
		})
	);
}

#[test]
fn schedstat_takes_the_run_queue_wait_not_the_cpu_time() {
	assert_eq!(parse_schedstat_run_queue_nanos("128831 4242 1"), Some(4242));
}

#[test]
fn open_files_max_takes_the_soft_limit() {
	let content = "Limit                     Soft Limit           Hard Limit           Units\nMax open files            1024                 524288               files\n";
	assert_eq!(parse_max_open_files(content), Some(1024));
}

#[test]
fn cgroup_path_comes_from_the_v2_line() {
	let content = "3:cpu:/legacy\n0::/user.slice/app.scope\n";
	assert_eq!(parse_cgroup_relative_path(content), Some("/user.slice/app.scope"));
}

#[test]
fn cgroup_io_keeps_one_row_per_device() {
	let content = "259:0 rbytes=100 wbytes=200 rios=3 wios=4 dbytes=5 dios=6\n259:1 rbytes=7 wbytes=8 rios=9 wios=10 dbytes=11 dios=12\n";
	let devices = parse_cgroup_io(content);
	assert_eq!(devices.len(), 2);
	assert_eq!(devices[0].device, "259:0");
	assert_eq!(devices[0].write_bytes, 200);
	assert_eq!(devices[1].discard_ios, 12);
}

#[test]
fn an_empty_cgroup_io_file_yields_no_devices() {
	assert!(parse_cgroup_io("").is_empty());
}

#[test]
fn an_unlimited_memory_max_is_none_not_a_huge_number() {
	let stat = "anon 489242624\nfile 24347705344\nfile_dirty 1593344\nfile_writeback 0\nslab 12\nsock 0\npgfault 100\npgmajfault 5\n";
	let memory = parse_cgroup_memory(stat, "25983082496", "max", "0", "max");
	assert_eq!(memory.max, None);
	assert_eq!(memory.current, 25983082496);
	assert_eq!(memory.anon, 489242624);
	assert_eq!(memory.major_page_faults, 5);
}

#[test]
fn cpu_throttling_fields_are_none_when_no_quota_is_set() {
	let cpu = parse_cgroup_cpu("usage_usec 1494667605\nuser_usec 1371935992\nsystem_usec 122731613\n");
	assert_eq!(cpu.usage_micros, 1494667605);
	assert_eq!(cpu.throttled_periods, None);

	let throttled = parse_cgroup_cpu(
		"usage_usec 1\nuser_usec 1\nsystem_usec 0\nnr_periods 10\nnr_throttled 3\nthrottled_usec 900\n",
	);
	assert_eq!(throttled.throttled_periods, Some(3));
	assert_eq!(throttled.throttled_micros, Some(900));
}

#[test]
fn pressure_without_a_full_line_still_parses_some() {
	let pressure = parse_pressure("some avg10=0.50 avg60=0.25 avg300=0.00 total=1393549\n").unwrap();
	assert_eq!(pressure.some.stalled_micros, 1393549);
	assert_eq!(pressure.some.avg10, 0.50);
	assert!(pressure.full.is_none());

	let both = parse_pressure(
		"some avg10=0.00 avg60=0.00 avg300=0.00 total=10\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=4\n",
	)
	.unwrap();
	assert_eq!(both.full.unwrap().stalled_micros, 4);
}

#[test]
fn a_pressure_file_that_is_missing_its_some_line_is_no_reading_at_all() {
	assert_eq!(parse_pressure(""), None);
}
