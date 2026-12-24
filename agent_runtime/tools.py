"""Optional tool adapters. The runtime does not execute model-generated commands."""

import json
from math import isfinite
import socket
import subprocess
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from .model import RetryableError, encode


def _timeout(context, limit):
    context.check_cancelled()
    context.check_deadline()
    remaining = context.remaining_seconds()
    if remaining is not None and remaining <= 0:
        raise TimeoutError("Step deadline exceeded")
    return limit if remaining is None else min(limit, remaining)


def _validate_timeout(value):
    if (isinstance(value, bool) or not isinstance(value, (float, int))
            or not isfinite(value) or value <= 0):
        raise ValueError("Timeout must be finite and positive")


class OllamaClient:
    """Opt-in JSON chat adapter for a local or explicitly configured Ollama server."""

    def __init__(self, model, base_url="http://127.0.0.1:11434", request_timeout=30.0):
        if not isinstance(model, str) or not model.strip():
            raise ValueError("An Ollama model is required")
        parsed = urlparse(base_url)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or
                parsed.username or parsed.password or parsed.query or parsed.fragment):
            raise ValueError("Expected an HTTP(S) Ollama server URL without credentials")
        _validate_timeout(request_timeout)
        self.model = model
        self.url = base_url.rstrip("/") + "/api/chat"
        self.request_timeout = request_timeout

    def chat(self, context, messages, json_mode=False):
        body = {"model": self.model, "messages": messages, "stream": False}
        if json_mode:
            body["format"] = "json"
        request = Request(self.url, data=encode(body).encode("utf-8"),
                          headers={"Content-Type": "application/json",
                                   "Idempotency-Key": context.idempotency_key},
                          method="POST")
        try:
            with urlopen(request, timeout=_timeout(context, self.request_timeout)) as response:
                data = response.read(2_000_001)
        except HTTPError as exc:
            status = exc.code
            exc.close()
            if status == 408 or status == 429 or 500 <= status < 600:
                raise RetryableError(f"Ollama returned HTTP {status}") from exc
            raise ValueError(f"Ollama returned HTTP {status}") from exc
        except (URLError, socket.timeout, ConnectionError) as exc:
            raise RetryableError("Ollama request failed") from exc
        context.check_deadline()
        if len(data) > 2_000_000:
            raise ValueError("Ollama response exceeded size limit")
        try:
            result = json.loads(data)
            output = result["message"]["content"]
        except (ValueError, TypeError, KeyError) as exc:
            raise ValueError("Invalid Ollama response") from exc
        if not isinstance(output, str) or not output.strip():
            raise ValueError("Ollama returned an empty response")
        return output


class CommandTool:
    """Execute an explicitly configured argv with JSON input/output, without a shell.

    This is a trusted local subprocess adapter, not a sandbox. Timeout terminates
    the direct child process; descendants and external effects are not rolled back.
    """

    def __init__(self, argv, timeout_seconds=30.0):
        if isinstance(argv, str):
            raise ValueError("CommandTool needs argv, not a shell command")
        self.argv = tuple(argv)
        if not self.argv or any(not isinstance(x, str) or not x for x in self.argv):
            raise ValueError("CommandTool needs a nonempty argv sequence")
        _validate_timeout(timeout_seconds)
        self.timeout_seconds = timeout_seconds

    def __call__(self, context):
        payload = {"input": context.input, "results": context.results,
                   "run_id": context.run_id, "step_id": context.step_id,
                   "attempt": context.attempt, "idempotency_key": context.idempotency_key}
        try:
            result = subprocess.run(
                self.argv, input=encode(payload).encode("utf-8"), capture_output=True,
                timeout=_timeout(context, self.timeout_seconds), check=False, shell=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("Command tool exceeded its timeout") from exc
        if result.returncode != 0:
            raise ValueError(f"Command tool exited with status {result.returncode}")
        try:
            return json.loads(result.stdout)
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError("Command tool returned invalid JSON") from exc
