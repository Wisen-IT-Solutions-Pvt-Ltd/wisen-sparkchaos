"""Send a real TCP connection through a local proxy that resets it. The job must reconnect."""

import http.client
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from _common import make_chaos
from wisen_sparkchaos import ChaosProxy, Experiment, NetworkFault, RetryPolicy


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"42")

    def log_message(self, *args):
        pass


server = HTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
retry = RetryPolicy(max_attempts=8, initial_delay=0.1)

with ChaosProxy("127.0.0.1", server.server_address[1]) as proxy:

    def fetch():
        connection = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=2)
        try:
            connection.request("GET", "/")
            return connection.getresponse().read().decode()
        finally:
            connection.close()

    chaos = make_chaos(allow_environment_faults=True)
    chaos.register_endpoint("metadata", proxy)  # a fault can only reach endpoints that were registered
    fault = NetworkFault(endpoint="metadata", mode="reset", duration_seconds=0.5)
    result = chaos.run(Experiment("reset", lambda ctx: retry.run(fetch, sleep=ctx.sleep), fault), approved=True)
    result.summary()
    result.assert_hypotheses_passed()
    assert proxy.is_clear()
server.shutdown()
