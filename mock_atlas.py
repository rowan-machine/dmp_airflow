from http.server import BaseHTTPRequestHandler, HTTPServer
import json

class MockAtlasHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/api/atlas/v2/entity":
            self.send_response(404)
            self.end_headers()
            return

        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length)

        print("\n--- Atlas Payload Received ---")

        if not body:
            print("⚠️ Empty request body")
        else:
            try:
                payload = json.loads(body)
                print(json.dumps(payload, indent=2))
            except json.JSONDecodeError:
                print("⚠️ Invalid JSON payload:")
                print(body.decode("utf-8", errors="ignore"))

        print("----------------------------------------")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"OK"}')


if __name__ == "__main__":
    server = HTTPServer(("localhost", 21000), MockAtlasHandler)
    print("Mock Atlas running on http://localhost:21000")
    server.serve_forever()
