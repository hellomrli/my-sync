#!/usr/bin/env python3
"""Exercise the C ABI used by Android: lifecycle, validation and real local sync."""

import argparse
import ctypes
import json
from pathlib import Path
import platform
import tempfile


def main():
    root = Path(__file__).resolve().parents[1]
    filename = {"Windows": "mysync_ffi.dll", "Darwin": "libmysync_ffi.dylib"}.get(platform.system(), "libmysync_ffi.so")
    parser = argparse.ArgumentParser()
    parser.add_argument("--library", type=Path, default=root / "target/debug" / filename)
    args = parser.parse_args()
    lib = ctypes.CDLL(str(args.library.resolve()))
    lib.mysync_call.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.mysync_call.restype = ctypes.c_void_p
    lib.mysync_free_string.argtypes = [ctypes.c_void_p]
    lib.mysync_free_string.restype = None

    def call(method, args=None, expect_ok=True):
        ptr = lib.mysync_call(method.encode(), json.dumps(args or {}).encode())
        assert ptr, "FFI returned a null response"
        try:
            result = json.loads(ctypes.string_at(ptr).decode())
        finally:
            lib.mysync_free_string(ptr)
        assert result.get("ok") == expect_ok, f"{method}: {result}"
        return result.get("data") if expect_ok else result["error"]

    # Windows may hold the process-wide SQLite handle until library shutdown.
    with tempfile.TemporaryDirectory(prefix="mysync-ffi-", ignore_cleanup_errors=True) as directory:
        temp = Path(directory)
        state, left, right = [temp / name for name in ["state", "left", "right"]]
        left.mkdir()
        right.mkdir()
        (left / "hello.txt").write_text("initial")
        assert call("version")["version"]
        call("init", {"dataDir": str(state)})
        assert call("init", {"dataDir": str(state)})["already"]
        call("init", {"dataDir": str(left)}, expect_ok=False)
        assert len(call("device_id")) == 26
        assert call("provider_schema", {"kind": "webdav"})["credentials"]

        account = call("add_account", {"kind": "webdav", "label": "test", "endpoint": "http://127.0.0.1:9/dav", "secrets": {"username": "u", "password": "p"}})
        job = call("create_job", {"name": "backup", "providerId": account["id"], "localRoot": str(left), "remoteRoot": "/backup", "schedule": "2h", "excludes": ["*.tmp"]})
        assert call("list_jobs")[0]["scheduleText"] == "每 2 小时"
        assert job["remoteRoot"].startswith("/backup/mysync-")
        call("delete_account", {"id": account["id"]}, expect_ok=False)
        call("create_job", {"name": "bad", "providerId": account["id"], "localRoot": str(left), "remoteRoot": "/backup", "schedule": "daily:25:00"}, expect_ok=False)

        run_id = call("new_run_id")
        call("cancel_run", {"runId": run_id})
        call("run_job", {"jobId": job["id"], "runId": run_id}, expect_ok=False)
        assert call("list_runs", {"jobId": job["id"]})[0]["status"] == "cancelled"
        assert call("list_snapshots", {"jobId": job["id"]}) == []
        assert call("run_due") == []
        call("run_job", {"jobId": job["id"]}, expect_ok=False)
        assert call("list_runs", {"jobId": job["id"]})[0]["status"] == "failed"
        call("delete_job", {"id": job["id"]})

        config = {"name": "local pair", "left": {"kind": "local", "root": str(left)}, "right": {"kind": "local", "root": str(right)}, "mode": "bidirectional", "schedule": "manual"}
        call("create_sync_task", {**config, "right": config["left"]}, expect_ok=False)
        task = call("create_sync_task", config)
        assert call("run_due") == [], "Manual sync tasks must not run on a platform wakeup"
        preview = call("run_sync_task", {"id": task["id"], "dryRun": True})
        assert preview["copied"] == 1 and not (right / "hello.txt").exists()
        assert not (left / ".mysync-sync").exists()
        run_id = call("new_run_id")
        report = call("run_sync_task", {"id": task["id"], "runId": run_id})
        assert (right / "hello.txt").read_text() == "initial"
        (left / "hello.txt").write_text("left edit")
        assert call("run_sync_task", {"id": task["id"], "runId": run_id}) == report
        assert (right / "hello.txt").read_text() == "initial", "Replayed IDs must not execute again"
        (right / "hello.txt").write_text("right edit")
        conflict = call("run_sync_task", {"id": task["id"]})
        assert conflict["conflicts"] == ["hello.txt"]
        assert (right / "hello.txt").read_text() == "left edit"
        assert any(p.is_file() and p.read_text() == "right edit" for p in (left / "_mysync_conflicts").rglob("*"))
        run_id = call("new_run_id")
        call("cancel_run", {"runId": run_id})
        call("run_sync_task", {"id": task["id"], "runId": run_id}, expect_ok=False)
        assert call("list_runs", {"jobId": task["id"]})[0]["status"] == "cancelled"
        assert call("events_after")
        assert call("poll_events")
        assert call("poll_events") == []

        cloud = call("create_sync_task", {"name": "cloud pair", "left": {"kind": "cloud", "account_id": account["id"], "root": "/one"}, "right": {"kind": "cloud", "account_id": account["id"], "root": "/two"}, "mode": "copy"})
        call("delete_account", {"id": account["id"]}, expect_ok=False)
        call("delete_sync_task", {"id": cloud["id"]})
        call("delete_account", {"id": account["id"]})
        call("configure_agent", {"url": "http://example.com", "token": "t" * 64, "allowedTasks": [task["id"]]}, expect_ok=False)
        call("configure_agent", {"url": "http://127.0.0.1:9", "token": "t" * 64, "allowedTasks": [task["id"]]})
        assert "token" not in json.dumps(call("agent_status"))
        call("delete_sync_task", {"id": task["id"]})
        assert call("list_sync_tasks") == []
        call("unknown_method", expect_ok=False)
    print("FFI acceptance passed: compatibility, validation, cancellation, due scheduling, local sync, conflicts, run replay, references and agent boundaries.")


if __name__ == "__main__":
    main()
