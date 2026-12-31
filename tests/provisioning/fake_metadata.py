"""EC2's metadata service with one answer: the notice in ``/run/metadata/instance-action``, 404 while there is none."""

from __future__ import annotations

import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

NOTICE = Path("/run/metadata/instance-action")
TOKEN = "token"


class Metadata(BaseHTTPRequestHandler):
    def _say(self, status: HTTPStatus, body: str = "") -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body.encode())

    def do_PUT(self) -> None:
        self._say(HTTPStatus.OK, TOKEN)

    def do_GET(self) -> None:
        if self.headers.get("X-aws-ec2-metadata-token") != TOKEN:
            self._say(HTTPStatus.UNAUTHORIZED)
        elif not self.path.endswith("/meta-data/spot/instance-action") or not NOTICE.exists():
            self._say(HTTPStatus.NOT_FOUND)
        else:
            self._say(HTTPStatus.OK, NOTICE.read_text())

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 -- the base class names it
        """Every builder looks each 2 s."""


ThreadingHTTPServer(("0.0.0.0", int(sys.argv[1])), Metadata).serve_forever()  # noqa: S104 -- the builders dial it
