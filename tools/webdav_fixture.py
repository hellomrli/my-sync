"""A strict local WebDAV fixture: no cloud credentials or Docker required."""

import base64
import hashlib
import http.server
import os
from pathlib import Path
import shutil
import threading
from urllib.parse import quote, unquote, urlsplit
from xml.sax.saxutils import escape


class WebDAV:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.fail_puts = 0
        self.next_list_response = {}
        self.absolute_hrefs = False
        fixture = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):
                pass

            def reply(self, status, body=b"", content_type="text/plain"):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Content-Type", content_type)
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)

            def target(self, url=None):
                raw = unquote(urlsplit(url or self.path).path)
                if raw != "/dav" and not raw.startswith("/dav/"):
                    raise ValueError("outside DAV prefix")
                target = (fixture.root / raw[len("/dav"):].lstrip("/")).resolve()
                if not target.is_relative_to(fixture.root):
                    raise ValueError("outside fixture")
                return target

            def authenticated(self):
                expected = "Basic " + base64.b64encode(b"user:pass").decode()
                if self.headers.get("Authorization") != expected:
                    self.reply(401)
                    return False
                return True

            def body(self):
                if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                    chunks = []
                    while True:
                        size = int(self.rfile.readline().split(b";")[0].strip(), 16)
                        if not size:
                            self.rfile.readline()
                            break
                        chunks.append(self.rfile.read(size))
                        assert self.rfile.read(2) == b"\r\n"
                    return b"".join(chunks)
                return self.rfile.read(int(self.headers.get("Content-Length", "0")))

            def do_PROPFIND(self):
                self.body()
                if not self.authenticated():
                    return
                with fixture.lock:
                    target = self.target()
                    if self.headers.get("Depth") == "1":
                        response = fixture.next_list_response.pop(target, None)
                        if response is not None:
                            self.reply(*response, content_type="application/xml")
                            return
                    if not target.exists():
                        self.reply(404)
                        return
                    items = [target]
                    if self.headers.get("Depth") != "0" and target.is_dir():
                        items.extend(sorted(target.iterdir()))
                    responses = []
                    prefix = fixture.url if fixture.absolute_hrefs else "/dav"
                    for item in items:
                        href = prefix if item == fixture.root else prefix + "/" + quote(item.relative_to(fixture.root).as_posix())
                        directory = item.is_dir()
                        if directory:
                            href += "/"
                        data = b"" if directory else item.read_bytes()
                        etag = hashlib.sha256(data).hexdigest()
                        responses.append(
                            f"<d:response><d:href>{escape(href)}</d:href><d:propstat><d:prop>"
                            f"<d:resourcetype>{'<d:collection/>' if directory else ''}</d:resourcetype>"
                            f"<d:getcontentlength>{len(data)}</d:getcontentlength>"
                            f"<d:getlastmodified>{self.date_time_string(item.stat().st_mtime)}</d:getlastmodified>"
                            f'<d:getetag>"{etag}"</d:getetag></d:prop>'
                            "<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>"
                        )
                    self.reply(207, ('<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">' + "".join(responses) + "</d:multistatus>").encode(), "application/xml")

            def do_MKCOL(self):
                if not self.authenticated():
                    return
                with fixture.lock:
                    target = self.target()
                    if target.exists():
                        self.reply(405)
                    elif not target.parent.is_dir():
                        self.reply(409)
                    else:
                        target.mkdir()
                        self.reply(201)

            def do_PUT(self):
                data = self.body()
                if not self.authenticated():
                    return
                with fixture.lock:
                    target = self.target()
                    if fixture.fail_puts:
                        fixture.fail_puts -= 1
                        self.reply(503)
                        return
                    if not target.parent.is_dir():
                        self.reply(409)
                        return
                    if target.exists() and self.headers.get("If-None-Match") == "*":
                        self.reply(412)
                        return
                    if target.is_dir():
                        self.reply(409)
                        return
                    existed = target.exists()
                    target.write_bytes(data)
                    if self.headers.get("X-OC-Mtime"):
                        mtime = int(self.headers["X-OC-Mtime"])
                        os.utime(target, (mtime, mtime))
                    self.reply(204 if existed else 201)

            def do_GET(self):
                if not self.authenticated():
                    return
                with fixture.lock:
                    target = self.target()
                    if not target.is_file():
                        self.reply(404)
                    else:
                        self.reply(200, target.read_bytes(), "application/octet-stream")

            def do_DELETE(self):
                if not self.authenticated():
                    return
                with fixture.lock:
                    target = self.target()
                    if target == fixture.root:
                        self.reply(403)
                    elif not target.exists():
                        self.reply(404)
                    else:
                        shutil.rmtree(target) if target.is_dir() else target.unlink()
                        self.reply(204)

            def do_MOVE(self):
                if not self.authenticated():
                    return
                with fixture.lock:
                    source = self.target()
                    target = self.target(self.headers["Destination"])
                    if not source.exists():
                        self.reply(404)
                    elif not target.parent.is_dir():
                        self.reply(409)
                    elif target.exists() and self.headers.get("Overwrite") == "F":
                        self.reply(412)
                    else:
                        os.replace(source, target)
                        self.reply(201)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/dav"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
