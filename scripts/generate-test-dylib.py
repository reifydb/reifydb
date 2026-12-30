#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB
import json
import os
import subprocess
import sys

REIFYDB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CFG = "reifydb_test_dylib"
LEFT_OUT = {
    "reifydb-benches",
    "cli",
    "reifydb-build",
    "reifydb-macro-impl",
    "reifydb-node",
    "reifydb-webassembly",
    "reifydb-uptime-backend",
    "reifydb-canvas-backend",
    "reifydb-test-dylib",
    "examples",
    "tests-limit",
    "tests-regression",
    "tests-integration",
    "tests-os-threads",
}
NO_DEFAULT = {"reifydb-sub-store"}
NO_LINE = {"reifydb-build", "reifydb-macro-impl", "reifydb-workspace-hack", "reifydb-test-dylib", "tidy"}
HEADER = "// SPDX-License-Identifier: Apache-2.0\n// Copyright (c) 2026 ReifyDB\n\n"
BUILD_RS = (
    HEADER
    + "use std::{env, fs, path::PathBuf};\n\n"
    + 'const EXPORTS: &[&str] = &["sqlite3_*"];\n\n'
    + "fn main() {\n"
    + '\tprintln!("cargo:rerun-if-changed=build.rs");\n'
    + '\tprintln!("cargo::rustc-check-cfg=cfg(%s)");\n' % CFG
    + '\tif env::var_os("CARGO_CFG_%s").is_none() {\n' % CFG.upper()
    + "\t\treturn;\n"
    + "\t}\n"
    + '\tlet out = PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR for build scripts"));\n'
    + '\tlet script = out.join("c-exports.ver");\n'
    + '\tlet names: String = EXPORTS.iter().map(|name| format!("\\t\\t{name};\\n")).collect();\n'
    + '\tfs::write(&script, format!("{{\\n\\tglobal:\\n{names}}};\\n")).expect("the export list is written to OUT_DIR");\n'
    + '\tprintln!("cargo:rustc-link-arg=-Wl,--version-script={}", script.display());\n'
    + '\tprintln!("cargo:rustc-link-arg=-Wl,-Bsymbolic");\n'
    + "}\n"
)

stale = []
check = False


def put(path, text):
    old = None
    if os.path.exists(path):
        with open(path) as f:
            old = f.read()
    if old == text:
        return
    if check:
        stale.append(path)
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def metadata(root):
    out = subprocess.check_output(
        ["cargo", "metadata", "--offline", "--no-deps", "--format-version", "1"],
        cwd=root,
        stderr=subprocess.DEVNULL,
    )
    return json.loads(out)


def is_member(pkg):
    if pkg["name"] in LEFT_OUT:
        return False
    return any(t["kind"] == ["lib"] and t["crate_types"] == ["lib"] for t in pkg["targets"])


def insertion_point(lines):
    at = 0
    i = 0
    depth = 0
    in_block = False
    while i < len(lines):
        s = lines[i].strip()
        if depth > 0:
            depth += s.count("[") - s.count("]")
            i += 1
            at = i
            continue
        if in_block:
            if "*/" in s:
                in_block = False
            i += 1
            at = i
            continue
        if s.startswith("/*"):
            in_block = "*/" not in s
            i += 1
            at = i
            continue
        if s.startswith("//!"):
            i += 1
            at = i
            continue
        if s.startswith("//") and not s.startswith("///"):
            i += 1
            at = i
            continue
        if s == "":
            i += 1
            continue
        if s.startswith("#!["):
            depth = s.count("[") - s.count("]")
            i += 1
            at = i
            continue
        break
    return at


def insert_line(path, gate, lib):
    with open(path) as f:
        text = f.read()
    if "extern crate %s;" % lib in text:
        return
    lines = text.split("\n")
    at = insertion_point(lines)
    block = "%s\nextern crate %s;" % (gate, lib)
    if at > 0 and lines[at - 1].strip() != "":
        block = "\n" + block
    if at < len(lines) and lines[at].strip() != "":
        block = block + "\n"
    lines.insert(at, block)
    put(path, "\n".join(lines))


def add_dependency(manifest, section, name, crate_dir, alias=None):
    with open(manifest) as f:
        text = f.read()
    rel = os.path.relpath(crate_dir, os.path.dirname(manifest))
    line = '%s = { path = "%s" }' % (name, rel)
    if alias:
        line = '%s = { package = "%s", path = "%s" }' % (alias, name, rel)
    if line in text:
        return
    text = text.rstrip("\n") + "\n\n[target.'cfg(%s)'.%s]\n%s\n" % (CFG, section, line)
    put(manifest, text)


def declare_cfg(manifest):
    with open(manifest) as f:
        text = f.read()
    if "check-cfg = ['cfg(%s)']" % CFG in text:
        return
    if "[lints]\nworkspace = true" in text:
        return
    if "[lints" in text:
        raise SystemExit("%s has a lints table, add cfg(%s) to it by hand" % (manifest, CFG))
    put(manifest, text.rstrip("\n") + "\n\n[lints.rust]\nunexpected_cfgs = { level = \"warn\", check-cfg = ['cfg(%s)'] }\n" % CFG)


def write_crate(crate_dir, name, package_lines, members, header=HEADER):
    deps = []
    for p in members:
        rel = os.path.relpath(os.path.dirname(p["manifest_path"]), crate_dir)
        extra = ", default-features = false" if p["name"] in NO_DEFAULT else ""
        deps.append('%s = { path = "%s"%s }' % (p["name"], rel, extra))
    put(
        os.path.join(crate_dir, "Cargo.toml"),
        "[package]\n"
        'name = "%s"\n'
        "%s"
        'description = "ReifyDB crates and their dependencies as one shared library for fast test rebuilds"\n'
        "publish = false\n\n"
        "[lib]\n"
        'crate-type = ["dylib"]\n'
        "doctest = false\n"
        "test = false\n\n"
        "[target.'cfg(%s)'.dependencies]\n%s\n" % (name, package_lines, CFG, "\n".join(deps)),
    )
    lines = [header.rstrip("\n"), "", "#![cfg(%s)]" % CFG, ""]
    for p in members:
        lib = next(t for t in p["targets"] if t["kind"] == ["lib"])
        lines.append("extern crate %s;" % lib["name"].replace("-", "_"))
    put(os.path.join(crate_dir, "src/lib.rs"), "\n".join(lines) + "\n")
    put(os.path.join(crate_dir, "build.rs"), header + BUILD_RS[len(HEADER) :])


def reifydb_members():
    meta = metadata(REIFYDB)
    members = sorted((p for p in meta["packages"] if is_member(p)), key=lambda p: p["name"])
    return meta, members


def generate_reifydb():
    meta, members = reifydb_members()
    names = {p["name"] for p in members}
    name = "reifydb-test-dylib"
    crate_dir = os.path.join(REIFYDB, "pkg/rust", name)
    write_crate(
        crate_dir,
        name,
        "version.workspace = true\nedition.workspace = true\nlicense.workspace = true\n"
        "authors.workspace = true\nrepository.workspace = true\n",
        members,
    )
    lib = name.replace("-", "_")
    for p in meta["packages"]:
        if p["name"] in NO_LINE:
            continue
        inside = p["name"] in names
        roots = []
        for t in p["targets"]:
            kind = t["kind"]
            if "custom-build" in kind or "proc-macro" in kind or "bench" in kind or "cdylib" in kind:
                continue
            if kind == ["lib"]:
                if t.get("test", True):
                    roots.append((t["src_path"], "#[cfg(all(test, %s))]" % CFG))
            elif kind == ["bin"]:
                roots.append((t["src_path"], "#[cfg(all(test, %s))]" % CFG if inside else "#[cfg(%s)]" % CFG))
            elif kind in (["test"], ["example"]):
                roots.append((t["src_path"], "#[cfg(%s)]" % CFG))
        if not roots:
            continue
        is_proc_macro = any("proc-macro" in t["kind"] for t in p["targets"])
        section = "dev-dependencies" if inside or is_proc_macro else "dependencies"
        add_dependency(p["manifest_path"], section, name, crate_dir)
        declare_cfg(p["manifest_path"])
        for path, gate in roots:
            insert_line(path, gate, lib)


def sibling_header(path):
    with open(path) as f:
        lines = f.read().split("\n")
    head = []
    for line in lines:
        if not line.startswith("//") or line.startswith("///") or line.startswith("//!"):
            break
        head.append(line)
    if not head:
        raise SystemExit("no license header found in %s" % path)
    return "\n".join(head) + "\n\n"


def declare_workspace_cfg(root):
    manifest = os.path.join(root, "Cargo.toml")
    with open(manifest) as f:
        text = f.read()
    if "[workspace.lints.rust]" not in text or "'cfg(%s)'" % CFG in text:
        return
    start = text.index("check-cfg = [", text.index("[workspace.lints.rust]"))
    end = text.index("]", start)
    put(manifest, text[:end] + ", 'cfg(%s)'" % CFG + text[end:])


def generate_sibling(root):
    declare_workspace_cfg(root)
    _, members = reifydb_members()
    repo = os.path.basename(root)
    name = "%s-test-dylib" % repo
    crate_dir = os.path.join(root, "test-dylib")
    lib = name.replace("-", "_")
    header = None
    for p in metadata(root)["packages"]:
        if p["name"] == name or not p["manifest_path"].startswith(root + os.sep):
            continue
        kinds = [k for t in p["targets"] for k in t["kind"]]
        rel = os.path.relpath(os.path.dirname(p["manifest_path"]), root)
        if "proc-macro" in kinds or "cdylib" in kinds or rel.startswith("fixture"):
            continue
        roots = []
        for t in p["targets"]:
            kind = t["kind"]
            if "custom-build" in kind or "bench" in kind:
                continue
            if kind == ["lib"]:
                if t.get("test", True):
                    roots.append((os.path.normpath(t["src_path"]), "#[cfg(all(test, %s))]" % CFG))
            elif kind in (["bin"], ["test"], ["example"]):
                roots.append((os.path.normpath(t["src_path"]), "#[cfg(%s)]" % CFG))
        if not roots:
            continue
        borrowed = any(not path.startswith(root + os.sep) for path, _ in roots)
        alias = "reifydb-test-dylib" if borrowed else None
        add_dependency(p["manifest_path"], "dependencies", name, crate_dir, alias)
        declare_cfg(p["manifest_path"])
        for path, gate in roots:
            if not path.startswith(root + os.sep):
                continue
            header = header or sibling_header(path)
            insert_line(path, gate, "reifydb_test_dylib" if borrowed else lib)
    write_crate(crate_dir, name, 'version = "0.0.0"\nedition = "2024"\n', members, header)


def main():
    global check
    args = [a for a in sys.argv[1:] if a != "--check"]
    check = "--check" in sys.argv[1:]
    root = os.path.abspath(args[0]) if args else REIFYDB
    if root == REIFYDB:
        generate_reifydb()
    else:
        generate_sibling(root)
    if stale:
        print("test dylib wiring is out of date, run scripts/generate-test-dylib.py for:")
        for path in stale:
            print("  " + os.path.relpath(path, root))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
