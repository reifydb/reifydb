# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

import gzip
import json
import shutil
from pathlib import Path

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
ASSETS = CRATE / "assets"
MODULES = HERE / "node_modules"
RUST = CRATE / "src" / "graphiql.rs"
CONTENT_TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".ttf": "font/ttf",
}


def pack(source):
    packed = gzip.compress(source.read_bytes(), 9, mtime=0)
    (ASSETS / f"{source.name}.gz").write_bytes(packed)


def rust_entry(source):
    return (
        "\tAsset {\n"
        f'\t\tname: "{source.name}",\n'
        f'\t\tcontent_type: "{CONTENT_TYPES[source.suffix]}",\n'
        f'\t\tgzip: include_bytes!("../assets/{source.name}.gz"),\n'
        "\t},\n"
    )


def licence_files(folder):
    names = ("license", "licence", "notice", "copying", "thirdpartynotices")
    return sorted(file for file in folder.iterdir() if file.is_file() and file.name.lower().startswith(names))


def licences():
    lock = json.loads((HERE / "package-lock.json").read_text())
    parts = []
    for path, package in sorted(lock["packages"].items()):
        folder = HERE / path
        if not path or package.get("dev") or not folder.is_dir():
            continue
        name = path.split("node_modules/")[-1]
        texts = [file.read_text(errors="replace").strip() for file in licence_files(folder)]
        parts.append("\n\n".join([f"{name} {package['version']} ({package['license']})", *texts]))
    return "\n\n\n".join(parts) + "\n"


def main():
    shutil.rmtree(ASSETS, ignore_errors=True)
    ASSETS.mkdir()
    pack(HERE / "dist" / "index.html")
    sources = sorted((HERE / "dist" / "assets").iterdir())
    for source in sources:
        pack(source)
    (ASSETS / "LICENSES").write_text(licences())
    rust = RUST.read_text()
    start = rust.index("const ASSETS")
    end = rust.index("];\n", start) + len("];\n")
    table = "const ASSETS: &[Asset] = &[\n" + "".join(map(rust_entry, sources)) + "];\n"
    RUST.write_text(rust[:start] + table + rust[end:])


main()
