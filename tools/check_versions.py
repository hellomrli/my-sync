#!/usr/bin/env python3
"""Reject mixed-version artifacts and tags before a release is published."""

import json
import os
from pathlib import Path
import re
import tomllib


def main():
    root = Path(__file__).resolve().parents[1]

    def toml(path):
        return tomllib.loads((root / path).read_text(encoding="utf-8"))

    version = toml("Cargo.toml")["workspace"]["package"]["version"]
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?", version):
        raise SystemExit(f"Invalid release version: {version}")
    versions = {
        "desktop Cargo.toml": toml("apps/desktop/src-tauri/Cargo.toml")["package"]["version"],
    }
    for path in ["apps/desktop/package.json", "apps/desktop/src-tauri/tauri.conf.json"]:
        versions[path] = json.loads((root / path).read_text(encoding="utf-8"))["version"]
    for path in ["Cargo.lock", "apps/desktop/src-tauri/Cargo.lock"]:
        for package in toml(path)["package"]:
            if package["name"].startswith("mysync-"):
                versions[f"{path}: {package['name']}"] = package["version"]
    android = (root / "apps/android/app/build.gradle.kts").read_text(encoding="utf-8")
    versions["Android versionName"] = re.search(r'versionName\s*=\s*"([^"]+)"', android)[1]
    for source, actual in versions.items():
        if actual != version:
            raise SystemExit(f"Version mismatch in {source}: {actual} != {version}")
    if requested := os.environ.get("REQUESTED_VERSION"):
        if requested != version:
            raise SystemExit(f"Requested release {requested} does not match source {version}")
    tag = f"v{version}"
    if os.environ.get("GITHUB_REF_TYPE") == "tag" and os.environ.get("GITHUB_REF_NAME") != tag:
        raise SystemExit(f"The release tag must be {tag}")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as file:
            file.write(f"version={version}\ntag={tag}\nprerelease={str('-' in version).lower()}\n")
    print(f"Release versions match: {tag}")


if __name__ == "__main__":
    main()
