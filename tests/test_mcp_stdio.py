import json
import subprocess
import sys
import unittest


PING = b'{"jsonrpc":"2.0","id":2,"method":"ping"}'


def frame(payload):
    return f"Content-Length: {len(payload)}\r\n\r\n".encode() + payload


class StdioTest(unittest.TestCase):
    def run_server(self, data):
        proc = subprocess.run([sys.executable, "-m", "cegitsu", "mcp"],
                              input=data, capture_output=True, timeout=10)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return proc.stdout

    def test_recover_from_bad_lines(self):
        cases = [
            (b"{", -32700, None),
            (b"\xff", -32700, None),
            (b"[]", -32600, None),
            (b"null", -32600, None),
            (b'{"method":42}', -32600, None),
            (b'{"id":1,"method":"tools/call","params":[1]}', -32602, 1),
            (b'{"id":3,"method":"initialize","params":false}', -32602, 3),
            (b'{"id":4,"method":"tools/call","params":{"name":[]}}', -32602, 4),
            (b'{"id":5,"method":"tools/call","params":{"name":"run_recipe","arguments":[]}}', -32602, 5),
        ]
        lines = [data for data, _, _ in cases] + [b'{"method":"notifications/initialized"}', PING]
        responses = [json.loads(line) for line in self.run_server(b"\n".join(lines)).splitlines()]
        self.assertEqual(len(responses), len(cases) + 1)
        for response, (_, code, req_id) in zip(responses, cases):
            self.assertEqual(response["error"]["code"], code)
            self.assertEqual(response["id"], req_id)
        self.assertEqual(responses[-1], {"jsonrpc": "2.0", "id": 2, "result": {}})

    def test_content_length_response_uses_same_framing(self):
        output = self.run_server(frame(b"{") + frame(PING))
        for key in ("error", "result"):
            header, payload = output.split(b"\r\n\r\n", 1)
            length = int(header.split(b":")[1])
            self.assertIn(key, json.loads(payload[:length]))
            output = payload[length:]
        self.assertEqual(output, b"")
