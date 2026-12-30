#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB
import collections
import datetime
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LEFT_OUT = {"reifydb-test-dylib", "reifydb-workspace-hack", "tidy"}


def metadata():
    out = subprocess.check_output(
        ["cargo", "metadata", "--offline", "--format-version", "1"], cwd=ROOT, stderr=subprocess.DEVNULL
    )
    return json.loads(out)


def source_lines(directory):
    total = 0
    for folder, _, names in os.walk(directory):
        if "/tests" in folder[len(directory) :]:
            continue
        for name in names:
            if name.endswith(".rs") and name != "tests.rs":
                with open(os.path.join(folder, name), errors="ignore") as f:
                    total += sum(1 for _ in f)
    return total


def graph():
    meta = metadata()
    members = set(meta["workspace_members"])
    name = {p["id"]: p["name"] for p in meta["packages"] if p["id"] in members}
    src = {}
    for p in meta["packages"]:
        if p["id"] in members and p["name"] not in LEFT_OUT:
            src[p["name"]] = os.path.join(os.path.dirname(p["manifest_path"]), "src")
    users = collections.defaultdict(set)
    for node in meta["resolve"]["nodes"]:
        if node["id"] not in members or name[node["id"]] in LEFT_OUT:
            continue
        for dep in node["deps"]:
            if dep["pkg"] not in members or name[dep["pkg"]] in LEFT_OUT:
                continue
            if any(kind["kind"] in (None, "build") for kind in dep["dep_kinds"]):
                users[name[dep["pkg"]]].add(name[node["id"]])
    return src, users


def above(users, crate):
    seen = set()
    stack = [crate]
    while stack:
        for user in users.get(stack.pop(), ()):
            if user not in seen:
                seen.add(user)
                stack.append(user)
    return seen


def history(src, days, until):
    command = ["git", "log", "-M", "--name-status", "--format=@%H"]
    if until:
        date = subprocess.check_output(["git", "log", "-1", "--format=%cI", until], cwd=ROOT, text=True).strip()
        start = datetime.datetime.fromisoformat(date) - datetime.timedelta(days=days)
        command.append("--since=%s" % start.isoformat())
    else:
        command.append("--since=%d days ago" % days)
    out = subprocess.check_output(command, cwd=ROOT, text=True)
    later = set()
    if until:
        later = set(subprocess.check_output(["git", "rev-list", until + "..HEAD"], cwd=ROOT, text=True).split())
    prefix = {os.path.relpath(path, ROOT) + "/": crate for crate, path in src.items()}
    today = {}
    commits = []
    current = None
    for line in out.splitlines():
        if line.startswith("@"):
            current = None if line[1:] in later else set()
            if current is not None:
                commits.append(current)
            continue
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        path = parts[-1]
        if parts[0].startswith("R"):
            today[parts[1]] = today.get(path, path)
        path = today.get(path, path)
        if current is None or not path.endswith(".rs") or not os.path.exists(os.path.join(ROOT, path)):
            continue
        for start, crate in prefix.items():
            if path.startswith(start):
                current.add(crate)
    return [commit for commit in commits if commit]


def main():
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    until = sys.argv[2] if len(sys.argv) > 2 else None
    src, users = graph()
    lines = {crate: source_lines(path) for crate, path in src.items()}
    commits = history(src, days, until)
    counts = collections.Counter(crate for commit in commits for crate in commit)
    total = sum(counts.values())
    reach = {crate: above(users, crate) | {crate} for crate in lines}
    cost = {crate: sum(lines[user] for user in reach[crate]) for crate in lines}
    weight = sum(counts[crate] * cost[crate] for crate in counts)
    score = weight / total
    own = sum(counts[crate] * lines[crate] for crate in counts) / total
    rebuilt = [set().union(*(reach[crate] for crate in commit)) for commit in commits]
    per_commit = sum(sum(lines[crate] for crate in crates) for crates in rebuilt) / len(commits)
    print("score %d   lines in tree %d   own crate only %d   touches %d in %d days" % (score, sum(lines.values()), own, total, days))
    print("per commit %d   commits %d   history ends at %s" % (per_commit, len(commits), until or "HEAD"))
    print("%-28s %8s %8s %8s %10s %6s" % ("crate", "lines", "touched", "above", "recompiled", "share"))
    for crate in sorted(counts, key=lambda crate: -counts[crate] * cost[crate])[:25]:
        print(
            "%-28s %8d %8d %8d %10d %5.1f%%"
            % (
                crate.replace("reifydb-", ""),
                lines[crate],
                counts[crate],
                len(above(users, crate)),
                cost[crate],
                100 * counts[crate] * cost[crate] / weight,
            )
        )


if __name__ == "__main__":
    sys.exit(main())
