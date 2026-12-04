#!/usr/bin/env python3
"""Preview the past-profile-pictures page locally.

Serves setup/base/static/profile-pics/ and proxies /_matrix/* requests to the
live homeserver so the current avatar and archived media load exactly as they
will in production.

Usage:
    python3 scripts/preview_profile_pics.py [--port 8765] [--server https://den.nutra.tk]
"""

import argparse
import functools
import http.server
import pathlib
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent / "setup/base/static/profile-pics"
STATIC_PREFIX = "/_matrix/static/profile-pics"


class Handler(http.server.SimpleHTTPRequestHandler):
    """Serve the gallery locally and proxy Matrix API requests upstream."""

    server_version = "ProfilePicsPreview/1.0"

    def __init__(self, *args, upstream: str, **kwargs):
        self.upstream = upstream.rstrip("/")
        super().__init__(*args, directory=str(ROOT), **kwargs)

    def do_GET(self):  # noqa: N802 - http.server API
        """Route Matrix API calls to the proxy and everything else to disk."""
        if self.path.startswith("/_matrix/") and not self.path.startswith(
            STATIC_PREFIX
        ):
            self.proxy()
            return
        if self.path == STATIC_PREFIX:
            self.send_response(302)
            self.send_header("Location", STATIC_PREFIX + "/")
            self.end_headers()
            return
        super().do_GET()

    def translate_path(self, path):
        """Map the gallery's clean URLs onto the embedded index file."""
        if path in (STATIC_PREFIX + "/", "/"):
            path = "/index.html"
        elif path.startswith(STATIC_PREFIX + "/"):
            offset = len(STATIC_PREFIX)
            path = path[offset:]
        return super().translate_path(path)

    def proxy(self):
        """Forward a Matrix request to the configured upstream server."""
        url = self.upstream + self.path
        request = urllib.request.Request(
            url, headers={"User-Agent": "ProfilePicsPreview/1.0"}
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                body = response.read()
                self.send_response(response.status)
                for header in ("Content-Type", "Content-Length", "Cache-Control"):
                    value = response.headers.get(header)
                    if value:
                        self.send_header(header, value)
                self.end_headers()
                self.wfile.write(body)
        except urllib.error.HTTPError as err:
            body = err.read()
            self.send_response(err.code)
            self.send_header(
                "Content-Type", err.headers.get("Content-Type", "text/plain")
            )
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except urllib.error.URLError as err:
            message = f"upstream unavailable: {err.reason}".encode()
            self.send_response(502)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(message)))
            self.end_headers()
            self.wfile.write(message)

    def log_message(self, format, *args):  # pylint: disable=redefined-builtin
        """Print requests without the default timestamp noise."""
        print(f"{self.address_string()} - {format % args}")


def main():
    """Parse options and serve the preview until interrupted."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--server", default="https://den.nutra.tk")
    args = parser.parse_args()

    handler = functools.partial(Handler, upstream=args.server)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    print(f"Preview: http://127.0.0.1:{args.port}{STATIC_PREFIX}/")
    print(f"Upstream: {args.server} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
