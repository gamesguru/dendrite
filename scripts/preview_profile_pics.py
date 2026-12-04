#!/usr/bin/env python3
"""Preview the oasis homepage and profile-picture archive locally.

Serves the rendered landing page at /_matrix/static/, the past-profile-pictures
page at /_matrix/static/profile-pics/, and proxies other /_matrix/* requests to
the live homeserver so the current avatar and archived media load exactly as
they will in production.

Usage:
    python3 scripts/preview_profile_pics.py [--port 8765] [--server https://den.nutra.tk]
"""

import argparse
import functools
import http.server
import os
import pathlib
import re
import urllib.error
import urllib.request

STATIC_DIR = pathlib.Path(__file__).resolve().parent.parent / "setup/base/static"
GALLERY_DIR = STATIC_DIR / "profile-pics"
STATIC_PREFIX = "/_matrix/static"
GALLERY_PREFIX = STATIC_PREFIX + "/profile-pics"


def render_homepage() -> bytes:
    """Render the embedded landing template with a local version string."""
    template = (STATIC_DIR / "index.gotmpl").read_text(encoding="utf-8")
    version = os.environ.get("DENDRITE_VERSION", "dev")
    return re.sub(r"{{\s*\.Version\s*}}", version, template).encode()


class Handler(http.server.SimpleHTTPRequestHandler):
    """Serve the local pages and proxy Matrix API requests upstream."""

    server_version = "ProfilePicsPreview/1.0"

    def __init__(self, *args, upstream: str, homepage: bytes, **kwargs):
        self.upstream = upstream.rstrip("/")
        self.homepage = homepage
        super().__init__(*args, directory=str(GALLERY_DIR), **kwargs)

    def do_GET(self):  # noqa: N802 - http.server API
        """Route Matrix API calls, the homepage, and the gallery."""
        if self.path.startswith("/_matrix/") and not self.path.startswith(
            STATIC_PREFIX
        ):
            self.proxy()
            return
        if self.path in ("/", STATIC_PREFIX, STATIC_PREFIX + "/"):
            self.serve_homepage()
            return
        if self.path == GALLERY_PREFIX:
            self.send_response(302)
            self.send_header("Location", GALLERY_PREFIX + "/")
            self.end_headers()
            return
        if self.path.startswith(GALLERY_PREFIX + "/"):
            super().do_GET()
            return
        self.send_error(404)

    def serve_homepage(self):
        """Serve the rendered landing page with the local header links."""
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(self.homepage)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(self.homepage)

    def translate_path(self, path):
        """Map gallery URLs onto the gallery's index file."""
        if path in (GALLERY_PREFIX + "/", GALLERY_PREFIX):
            path = "/index.html"
        elif path.startswith(GALLERY_PREFIX + "/"):
            path = path[len(GALLERY_PREFIX) :]
        else:
            path = "/index.html"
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

    handler = functools.partial(
        Handler, upstream=args.server, homepage=render_homepage()
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    print(f"Homepage: http://127.0.0.1:{args.port}{STATIC_PREFIX}/")
    print(f"Gallery:  http://127.0.0.1:{args.port}{GALLERY_PREFIX}/")
    print(f"Upstream: {args.server} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
