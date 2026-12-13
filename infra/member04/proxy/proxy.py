import base64
import hmac
import http.client
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qsl, urlencode

password = (
    Path.home()
    / "cdr-member04/secrets/clickhouse-reader.password"
).read_text().strip()

expected = "Basic " + base64.b64encode(
    f"cdr_api_reader:{password}".encode()
).decode()

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def do_POST(self):
        if self.client_address[0] != "172.21.0.2":
            self.send_error(403)
            return

        supplied = self.headers.get("Authorization", "")

        if not hmac.compare_digest(supplied, expected):
            self.send_error(401)
            return

        conn = None

        try:
            target = urlsplit(self.path)

            if target.path != "/" or target.netloc:
                self.send_error(400)
                return

            args = dict(parse_qsl(target.query))

            args["readonly"] = "1"

            length = int(self.headers.get("Content-Length", "0"))

            if not 0 < length <= 65536:
                self.send_error(400)
                return

            body = self.rfile.read(length)

            if not body.lstrip().upper().startswith(b"SELECT "):
                self.send_error(403)
                return

            conn = http.client.HTTPConnection(
                "127.0.0.1", 8123, timeout=8
            )

            conn.request(
                "POST",
                "/?" + urlencode(args),
                body=body,
                headers={"Authorization": expected}
            )

            response = conn.getresponse()
            data = response.read(8_000_001)

            if len(data) > 8_000_000:
                self.send_error(502)
                return

            self.send_response(response.status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        except Exception:
            self.send_error(502)

        finally:
            if conn:
                conn.close()

server = ThreadingHTTPServer(
    ("172.21.0.1", 18124), Handler
)

print("AUTHENTICATED PROXY READY", flush=True)

server.serve_forever()
