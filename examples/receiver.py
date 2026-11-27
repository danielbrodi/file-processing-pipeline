"""Print the local contacts demo's completion event to Compose logs."""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/events":
            self.send_error(404)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise ValueError
            event = json.loads(self.rfile.read(size))
        except ValueError:
            self.send_error(400)
            return
        print(json.dumps(event), flush=True)
        self.send_response_only(204)
        self.end_headers()


if __name__ == "__main__":
    with HTTPServer(("", 8080), Receiver) as server:
        server.serve_forever()
