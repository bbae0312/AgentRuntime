from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys
import threading
import unittest

from agent_runtime import CommandTool, OllamaClient, RetryableError, StepContext


class ToolTests(unittest.TestCase):
    def setUp(self):
        self.ctx = StepContext("run", "tool", 1, "stable-key", {"x": 7}, {})

    def test_command_tool_json(self):
        tool = CommandTool([sys.executable, "-c",
                            "import json,sys; d=json.load(sys.stdin); print(json.dumps(d['input']))"])
        self.assertEqual(tool(self.ctx), {"x": 7})

    def test_command_tool_timeout(self):
        tool = CommandTool([sys.executable, "-c", "import time; time.sleep(2)"], timeout_seconds=0.1)
        with self.assertRaises(TimeoutError):
            tool(self.ctx)

    def test_command_tool_nonzero_exit(self):
        with self.assertRaises(ValueError):
            CommandTool([sys.executable, "-c", "raise SystemExit(2)"])(self.ctx)

    def test_ollama_request_and_transient_response(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append((self.path, self.headers["Idempotency-Key"], body))
                if len(requests) == 1:
                    self.send_response(503)
                    self.end_headers()
                    return
                payload = json.dumps({"message": {"content": "answer"}}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.shutdown)
        client = OllamaClient("test-model", f"http://127.0.0.1:{server.server_port}")
        messages = [{"role": "user", "content": "test"}]
        with self.assertRaises(RetryableError):
            client.chat(self.ctx, messages, json_mode=True)
        self.assertEqual(client.chat(self.ctx, messages, json_mode=True), "answer")
        self.assertEqual(requests[0], requests[1])
        self.assertEqual(requests[1][0], "/api/chat")
        self.assertEqual(requests[1][1], "stable-key")
        self.assertEqual(requests[1][2], {
            "model": "test-model", "messages": messages, "stream": False, "format": "json",
        })

    def test_model_dag_reuses_committed_model_response(self):
        from pathlib import Path
        import tempfile
        from agent_runtime import Runtime
        from agent_runtime.demo import make_dag_demo

        calls = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                calls.append(body)
                content = '{"topic":"health"}' if body.get("format") == "json" else "Check health endpoint"
                payload = json.dumps({"message": {"content": content}}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.shutdown)
        workflow = make_dag_demo(OllamaClient("test-model", f"http://127.0.0.1:{server.server_port}"))

        class Crash(BaseException):
            pass

        def interrupt(phase, context):
            if phase == "after_commit" and context.step_id == "plan":
                raise Crash()

        with tempfile.TemporaryDirectory() as directory:
            runtime = Runtime(Path(directory) / "db.sqlite3", 2)
            with self.assertRaises(Crash):
                runtime.run(workflow, "model-run", {"task": "health check"}, interrupt)
            result = runtime.run(workflow, "model-run", {"task": "health check"})
            self.assertEqual(result["summarize"]["recommendation"], "Check health endpoint")
            self.assertEqual(len(calls), 2)
            self.assertEqual(runtime.run(workflow, "model-run", {"task": "health check"}), result)
            self.assertEqual(len(calls), 2)
