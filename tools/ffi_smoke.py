#!/usr/bin/env python3
"""FFI 端到端冒烟测试：用 ctypes 调 C ABI，验证 Android/其它语言将复用的同一套接口。

先构建：cargo build -p mysync-ffi
再运行：python3 tools/ffi_smoke.py
"""

import ctypes
import json
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIB = os.path.join(ROOT, "target", "debug", "libmysync_ffi.so")


def main() -> int:
    if not os.path.exists(LIB):
        print(f"找不到 {LIB}，请先 cargo build -p mysync-ffi", file=sys.stderr)
        return 1

    lib = ctypes.CDLL(LIB)
    lib.mysync_call.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.mysync_call.restype = ctypes.c_void_p
    lib.mysync_free_string.argtypes = [ctypes.c_void_p]

    def call(method, args=None, expect_ok=True):
        payload = json.dumps(args or {}).encode()
        ptr = lib.mysync_call(method.encode(), payload)
        try:
            out = json.loads(ctypes.string_at(ptr).decode())
        finally:
            lib.mysync_free_string(ptr)
        if expect_ok and not out.get("ok"):
            raise RuntimeError(f"{method} 失败: {out}")
        return out

    data_dir = tempfile.mkdtemp(prefix="mysync-ffi-")
    local = tempfile.mkdtemp(prefix="mysync-local-")
    with open(os.path.join(local, "hello.txt"), "w", encoding="utf-8") as f:
        f.write("hi")

    print("version:", call("version")["data"])
    print("init ->", call("init", {"dataDir": data_dir})["data"]["db"])

    account = call(
        "add_account",
        {
            "kind": "webdav",
            "label": "冒烟测试盘",
            "endpoint": "http://127.0.0.1:9/dav",
            "secrets": {"username": "u", "password": "p"},
        },
    )["data"]
    print("account:", account["label"])

    job = call(
        "create_job",
        {
            "name": "文档",
            "providerId": account["id"],
            "localRoot": local,
            "remoteRoot": "/backup/docs",
            "schedule": "2h",
            "excludes": ["*.tmp"],
        },
    )["data"]
    print("job:", job["name"])

    jobs = call("list_jobs")["data"]
    assert len(jobs) == 1 and jobs[0]["scheduleText"] == "每 2 小时", jobs
    print("list_jobs ok:", jobs[0]["scheduleText"])

    # 指向一个必然连不上的地址：应返回明确错误，而不是崩溃
    bad = call("run_job", {"jobId": job["id"]}, expect_ok=False)
    assert bad["ok"] is False and bad["error"]
    print("run_job 错误路径 ok:", bad["error"][:50])

    events = call("poll_events")["data"]
    assert isinstance(events, list)
    print("events:", [e["type"] for e in events])

    call("delete_job", {"id": job["id"]})
    assert call("list_jobs")["data"] == []
    print("FFI 冒烟测试通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
