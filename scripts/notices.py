"""Prints the licences of all crates in the released binaries.

Usage: python3 scripts/notices.py

Requires Cargo. The licences of Rust's standard library are left out, because they are in a file that comes with
Rust.
"""

import collections
import json
import pathlib
import re
import subprocess

LICENCE_FILE_NAME = re.compile(r"(licen[cs]e|copying|copyright|notice|unlicense)([-_.].*)?", re.IGNORECASE)


def main():
    crates_by_licence_text = collections.defaultdict(list)
    for package in packages_used_by_yonder():
        for text in licence_texts(package):
            crates_by_licence_text[text].append(name_version_and_licence(package))

    for text, crates in sorted(crates_by_licence_text.items(), key=lambda item: (item[1], item[0])):
        print("=" * 80, *sorted(crates), "", text, "", sep="\n")


def packages_used_by_yonder():
    # `cargo metadata` also lists crates that only the build or the tests use, and only `cargo tree` can leave
    # them out. `--target all` adds a few crates for platforms without a released binary, which is harmless.
    options = ["--target", "all", "--edges", "normal,no-proc-macro", "--prefix", "none", "--format", "{p}"]
    tree = run("cargo", "tree", "--locked", *options)
    names_and_versions = {tuple(line.split()[:2]) for line in tree.splitlines()}

    metadata = json.loads(run("cargo", "metadata", "--locked", "--format-version", "1"))
    for package in metadata["packages"]:
        # Only Yonder itself is a local package, which has no source.
        is_yonder = package["source"] is None
        if not is_yonder and (package["name"], f"v{package['version']}") in names_and_versions:
            yield package


def licence_texts(package):
    directory = pathlib.Path(package["manifest_path"]).parent
    paths = sorted(directory.rglob("*"))
    files = [path for path in paths if path.is_file() and LICENCE_FILE_NAME.fullmatch(path.name)]

    if not files:
        # Some crates are published without their licence text, so we use the Apache licence that comes with Rust.
        assert "Apache-2.0" in package["license"], f"no licence text for {name_version_and_licence(package)}"
        sysroot = pathlib.Path(run("rustc", "--print", "sysroot").strip())
        files = [sysroot / "share/doc/rust/licenses/Apache-2.0.txt"]

    return {path.read_text(encoding="utf-8").strip() for path in files}


def name_version_and_licence(package):
    return f"{package['name']} {package['version']} ({package['license']})"


def run(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, encoding="utf-8").stdout


if __name__ == "__main__":
    main()
