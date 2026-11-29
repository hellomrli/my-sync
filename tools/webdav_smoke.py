#!/usr/bin/env python3
"""Exercise the real CLI and HTTP provider, including repository recovery."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile

from webdav_fixture import WebDAV


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=Path(__file__).resolve().parents[1] / "target/debug/mysync")
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory(prefix="mysync-webdav-") as directory:
        temp = Path(directory)
        home = temp / "state"

        def run(*command, data_dir=home, expect_failure=False):
            result = subprocess.run([str(binary), "--data-dir", str(data_dir), *map(str, command)], capture_output=True, text=True, encoding="utf-8", timeout=60)
            if expect_failure:
                assert result.returncode != 0, f"CLI unexpectedly succeeded: {command}\n{result.stdout}"
                return result.stderr
            if result.returncode:
                raise RuntimeError(f"CLI {command[0]} failed:\n{result.stdout}\n{result.stderr}")
            return result.stdout

        def account(url, data_dir=home):
            output = run("provider", "add", "--kind", "webdav", "--label", "local-test", "--endpoint", url,
                         "--secret", "username=user", "--secret", "password=pass", data_dir=data_dir)
            return re.search(r"[0-9A-HJKMNP-TV-Z]{26}", output)[0]

        with WebDAV(temp / "dav") as dav:
            account_id = account(dav.url)
            source = temp / "source"
            (source / "nested folder" / "deeper").mkdir(parents=True)
            (source / "empty").mkdir()
            relative = Path("nested folder/deeper/read me.txt")
            (source / relative).write_bytes(b"original")
            (source / "zero").touch()
            run("job", "add", "--name", "http-backup", "--provider", account_id, "--local", source, "--remote", "/backups", "--parallel", "2")
            with closing(sqlite3.connect(home / "mysync.db")) as db:
                job_id, root = db.execute("SELECT id,remote_root FROM jobs").fetchone()
            run("job", "run", job_id, "--dry-run")
            assert not (dav.root / root.lstrip("/")).exists(), "Dry run modified remote repository"
            run("job", "run", job_id)
            with closing(sqlite3.connect(home / "mysync.db")) as db:
                first = db.execute("SELECT id FROM snapshots WHERE status='ok' ORDER BY created_at").fetchone()[0]
            (source / relative).write_bytes(b"modified content")
            run("job", "run", job_id)
            restored = temp / "restore-first"
            run("job", "restore", job_id, "--snapshot", first, "--to", restored)
            assert (restored / relative).read_bytes() == b"original"
            assert (restored / "empty").is_dir()
            assert (restored / "zero").read_bytes() == b""
            discovered = json.loads(run("repository", "discover", account_id, "--root", "/backups"))
            assert discovered[0]["template"]["remote_root"] == root

            # A fresh installation can also recover the pre-descriptor format.
            (dav.root / root.lstrip("/") / ".mysync/repository.json").unlink()
            fresh = temp / "fresh-state"
            fresh_account = account(dav.url, fresh)
            restored = temp / "fresh-restore"
            run("repository", "import", fresh_account, "--root", root, "--to", restored, data_dir=fresh)
            run("job", "restore", job_id, "--to", restored, data_dir=fresh)
            assert (restored / relative).read_bytes() == b"modified content"

            shared = temp / "shared"
            (shared / "nested").mkdir(parents=True)
            (shared / "nested/file").write_text("left revision")
            run("provider", "mkdir", account_id, "/shared")
            output = run("sync", "add", "--name", "real-http-sync", "--left", f"local:{shared}",
                         "--right", f"cloud:{account_id}:/shared")
            task, _ = json.JSONDecoder().raw_decode(output)
            sync_id = task["id"]
            run("sync", "run", sync_id)
            assert (dav.root / "shared/nested/file").read_text() == "left revision"
            generation = json.loads(run("sync", "status", sync_id))["baseline"]["generation"]
            omitted_child = (b'<multistatus xmlns="DAV:"><response><href>/dav/shared/nested/</href>'
                             b'<propstat><prop><resourcetype><collection/></resourcetype></prop>'
                             b'<status>HTTP/1.1 200 OK</status></propstat></response></multistatus>')
            for response in [(404, b""), (200, b"<html/>"), (207, b'<d:multistatus xmlns:d="DAV:">'), (207, omitted_child)]:
                dav.next_list_response[dav.root / "shared/nested"] = response
                run("sync", "run", sync_id, expect_failure=True)
                assert (shared / "nested/file").read_text() == "left revision"
                assert (dav.root / "shared/nested/file").read_text() == "left revision"
                state = json.loads(run("sync", "status", sync_id))
                assert state["baseline"]["generation"] == generation and state["pending"] is None
                assert not (dav.root / "shared/.mysync-sync/writer.json").exists()
            dav.absolute_hrefs = True
            remote_name = "笔记 #1%25.txt"
            (dav.root / "shared/nested" / remote_name).write_bytes(b"remote original")
            (dav.root / "shared/nested/file").write_text("remote changed revision")
            run("sync", "run", sync_id)
            assert (shared / "nested/file").read_text() == "remote changed revision"
            assert (shared / "nested" / remote_name).read_bytes() == b"remote original"
            (dav.root / "shared/nested" / remote_name).unlink()
            (shared / "nested/file").unlink()
            run("sync", "run", sync_id)
            assert not (shared / "nested" / remote_name).exists()
            assert next((shared / ".mysync-sync/archives").rglob(remote_name)).read_bytes() == b"remote original"
            assert not (dav.root / "shared/nested/file").exists()
            assert list((dav.root / "shared/.mysync-sync/archives").rglob("file"))
            assert not (dav.root / "shared/.mysync-sync/writer.json").exists()
            print("WebDAV HTTP acceptance passed: nested backup, old-version restore, fresh legacy import, incomplete listing rejection, bidirectional edits, archived deletion.")


if __name__ == "__main__":
    main()
