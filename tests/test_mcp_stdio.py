import io
import json
import subprocess
import sys
import threading
import unittest
from http.client import HTTPConnection
from http.server import HTTPServer
from unittest.mock import Mock, patch

from cegitsu import mcp_server as server


PING = b'{"jsonrpc":"2.0","id":2,"method":"ping"}'
INVALID_PINGS = tuple(
    b'{"jsonrpc":"2.0","id":' + token + b',"method":"ping"}'
    for token in (b"NaN", b"Infinity", b"-Infinity")
)


def frame(payload):
    return f"Content-Length: {len(payload)}\r\n\r\n".encode() + payload


class StdioTest(unittest.TestCase):
    def run_server(self, data, exit_code=0):
        proc = subprocess.run([sys.executable, "-m", "cegitsu", "mcp"],
                              input=data, capture_output=True, timeout=10)
        self.assertEqual(proc.returncode, exit_code, proc.stderr)
        return proc.stdout

    def test_recover_from_bad_lines(self):
        cases = [
            (b"{", -32700, None),
            (b"\xff", -32700, None),
            (b"[]", -32600, None),
            (b"null", -32600, None),
            (b'{"method":"ping"}', -32600, None),
            (b'{"jsonrpc":"1.0","method":"ping"}', -32600, None),
            (b'{"jsonrpc":"2.0","method":42}', -32600, None),
            (b'{"jsonrpc":"2.0","method":""}', -32600, None),
            (b'{"jsonrpc":"2.0","id":true,"method":"ping"}', -32600, None),
            (b'{"jsonrpc":"2.0","id":1e500,"method":"ping"}', -32600, None),
            (b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[]}', -32602, 1),
            (b'{"jsonrpc":"2.0","id":3,"method":"initialize","params":false}', -32602, 3),
            (b'{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":[]}}', -32602, 4),
            (b'{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"run_recipe","arguments":[]}}', -32602, 5),
            (b'{"jsonrpc":"2.0","id":6,"method":"initialize","params":{"protocolVersion":1e500}}', -32602, 6),
        ]
        cases.extend((data, -32700, None) for data in INVALID_PINGS)
        lines = [data for data, _, _ in cases] + [PING]
        responses = [json.loads(line) for line in self.run_server(b"\n".join(lines)).splitlines()]
        self.assertEqual(len(responses), len(cases) + 1)
        for response, (_, code, req_id) in zip(responses, cases):
            self.assertEqual(response["error"]["code"], code)
            self.assertEqual(response["id"], req_id)
        self.assertEqual(responses[-1], {"jsonrpc": "2.0", "id": 2, "result": {}})

    def test_notifications_and_explicit_null_ids(self):
        lines = [
            b'{"jsonrpc":"2.0","method":"notifications/initialized"}',
            b'{"jsonrpc":"2.0","method":"ping"}',
            b'{"jsonrpc":"2.0","method":"tools/list"}',
            b'{"jsonrpc":"2.0","method":"unknown"}',
            b'{"jsonrpc":"2.0","method":"tools/call","params":false}',
            b'{"jsonrpc":"2.0","id":null,"method":"unknown"}',
            b'{"jsonrpc":"2.0","id":null,"method":"notifications/unknown"}',
            b'{"jsonrpc":"2.0","id":null,"method":"ping","params":null}',
        ]
        responses = [json.loads(line) for line in self.run_server(b"\n".join(lines)).splitlines()]
        self.assertEqual(len(responses), 3)
        for response in responses[:2]:
            self.assertIsNone(response["id"])
            self.assertEqual(response["error"]["code"], -32601)
        self.assertEqual(responses[2], {"jsonrpc": "2.0", "id": None, "result": {}})

    def test_content_length_response_uses_same_framing(self):
        output = self.run_server(frame(b"{") + b"Content-Type: application/json\r\n" + frame(PING))
        for key in ("error", "result"):
            header, payload = output.split(b"\r\n\r\n", 1)
            length = int(header.split(b":")[1])
            self.assertIn(key, json.loads(payload[:length]))
            output = payload[length:]
        self.assertEqual(output, b"")

    def test_incomplete_headers_are_fatal(self):
        for data in (b"Content-Length: 0", b"Content-Length: 0\r\n",
                     b"Content-Length: 0\nContent-Type: application/json",
                     b"Content-Type: application/json\r\n\r\n"):
            with self.subTest(data=data):
                self.assertEqual(self.run_server(data, exit_code=1), b"")


class RpcTest(unittest.TestCase):
    def test_null_arguments_are_empty_but_other_falsy_values_are_invalid(self):
        handler = Mock(return_value={})
        params = {"name": "list_projects", "arguments": None}
        request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}
        with patch.dict(server.TOOL_HANDLERS, {"list_projects": handler}):
            self.assertFalse(server.handle_rpc(request)["result"]["isError"])
            for value in (False, [], 0, ""):
                params["arguments"] = value
                self.assertEqual(server.handle_rpc(request)["error"]["code"], -32602)
        handler.assert_called_once_with({})

    def test_initialize_protocol_version(self):
        request = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": None}
        self.assertEqual(server.handle_rpc(request)["result"]["protocolVersion"], "2024-11-05")
        for value in (None, "", False, 1, []):
            request["params"] = {"protocolVersion": value}
            self.assertEqual(server.handle_rpc(request)["error"]["code"], -32602)
        request["params"] = {"protocolVersion": "2025-03-26"}
        self.assertEqual(server.handle_rpc(request)["result"]["protocolVersion"], "2025-03-26")

    def test_nonfinite_output_is_rejected(self):
        message = {"id": float("nan")}
        with self.assertRaises(ValueError):
            server._write_message(io.BytesIO(), message, "line")
        with self.assertRaises(ValueError):
            server._CegitsuHttpHandler._send_json(Mock(), 200, message)

    def test_http_rejects_nonstandard_constants(self):
        with HTTPServer(("127.0.0.1", 0), server._CegitsuHttpHandler) as httpd:
            thread = threading.Thread(target=httpd.serve_forever, args=(0.05,))
            thread.start()
            conn = HTTPConnection(*httpd.server_address, timeout=5)
            try:
                for data in INVALID_PINGS:
                    conn.request("POST", "/mcp", data)
                    response = conn.getresponse()
                    self.assertEqual(response.status, 400)
                    self.assertEqual(json.loads(response.read())["error"]["code"], -32700)
                conn.request("POST", "/mcp", b'{"jsonrpc":"2.0","method":"ping","params":[]}')
                response = conn.getresponse()
                self.assertEqual(response.status, 202)
                self.assertEqual(response.read(), b"")
            finally:
                conn.close()
                httpd.shutdown()
                thread.join()
