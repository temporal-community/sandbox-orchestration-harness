"""Own one native CLI and its descendants without deleting compute."""

from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import socket
import socketserver
import subprocess
import threading
import time

SOCKET = "/run/native-demo.sock"
IDENTITY = Path("/run/runtime-identity.json")


def guest_processes() -> list[int]:
    """Return live processes in the container's dedicated native user namespace."""
    result = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdecimal():
            try:
                fields = dict(line.split(":", 1) for line in (entry / "status").read_text().splitlines() if ":" in line)
                if fields["Uid"].split()[0] == "1000" and fields["State"].strip()[0] != "Z":
                    result.append(int(entry.name))
            except (OSError, KeyError):
                pass
    return result


class NativeOwner:
    """Serialize native launches and observe shutdown independently of deletion."""

    def __init__(self, command: tuple[str, ...] = ("/opt/native-demo/bin/claude",)) -> None:
        """Prepare an owner; command permits an isolated process-lifetime test."""
        self.command = command
        self.lock = threading.RLock()
        self.process: subprocess.Popen | None = None
        self.launch_id = ""
        self.attached = False

    def status(self) -> dict:
        """Read the provider identity and actual native process observations."""
        with self.lock:
            if self.process is not None:
                self.process.poll()
            return {**json.loads(IDENTITY.read_text()), "launch_id": self.launch_id,
                    "processes": guest_processes(),
                    "exit_code": self.process.returncode if self.process is not None else None}

    def start(self, request: dict) -> subprocess.Popen:
        """Launch one exact CLI; refuse stale identities or concurrent consumers."""
        with self.lock:
            identity = json.loads(IDENTITY.read_text())
            if request["binding"] != identity:
                raise ValueError("native binding differs from provider identity")
            launch = request.get("launch_id")
            if not isinstance(launch, str) or not launch or launch == self.launch_id:
                raise ValueError("native connection requires a new launch identity")
            if self.attached or guest_processes():
                raise ValueError("previous native input consumer is active")
            args = request["args"]
            if not isinstance(args, list) or not all(isinstance(x, str) for x in args):
                raise ValueError("native arguments must be strings")
            subprocess.run(["/opt/native-demo/venv/bin/python", "/opt/native-demo/bin/admit.py",
                            identity["package_sha256"]], check=True, capture_output=True, timeout=15)
            environment, cwd = self.prepare_launch(identity)
            with open("/workspace/native.stderr", "ab", buffering=0) as stderr:
                self.process = subprocess.Popen(
                    [*self.command, *args], stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=stderr, cwd=cwd, env=environment,
                    user=1000, group=1000, start_new_session=True,
                )
            self.launch_id, self.attached = launch, True
            return self.process

    def prepare_launch(self, identity: dict) -> tuple[dict[str, str], str]:
        """Prepare the fixed native environment after immutable package admission."""
        environment = {
            "PATH": "/opt/native-demo/venv/bin:/usr/local/bin:/usr/bin:/bin",
            "HOME": "/workspace/home", "CLAUDE_CONFIG_DIR": "/workspace/home/.claude",
            "ANTHROPIC_API_KEY": "offline-native-demo", "ANTHROPIC_BASE_URL": "http://model:8080",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "CLAUDE_CODE_ENTRYPOINT": "sdk-py",
            "CLAUDE_AGENT_SDK_VERSION": "0.2.168", "CLAUDE_CODE_SDK_READS_SESSION_STATE": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        return environment, "/workspace"

    def stop(self, expected_launch_id: str | None = None) -> dict:
        """Refuse stale attachments before stopping and observing native descendants."""
        with self.lock:
            if expected_launch_id is not None and expected_launch_id != self.launch_id:
                raise ValueError("native stop identity differs from the current launch")
            until = time.monotonic() + 5
            while guest_processes() and time.monotonic() < until:
                if self.process is not None:
                    self.process.poll()
                time.sleep(0.05)
            for sig in (signal.SIGTERM, signal.SIGKILL):
                for pid in guest_processes():
                    try:
                        os.kill(pid, sig)
                    except ProcessLookupError:
                        pass
                until = time.monotonic() + 2
                while guest_processes() and time.monotonic() < until:
                    time.sleep(0.05)
            if self.process is not None:
                self.process.wait(timeout=1)
            while True:
                try:
                    if os.waitpid(-1, os.WNOHANG)[0] == 0:
                        break
                except ChildProcessError:
                    break
            result = self.status()
            if result["processes"]:
                raise RuntimeError("native processes survived stop")
            return result


class Handler(socketserver.StreamRequestHandler):
    """Handle fixed local controls and relay opaque native stdin/stdout bytes."""

    def handle(self) -> None:
        """Serve one control message or an exclusive attached native stream."""
        owner = self.server.owner
        try:
            raw = self.rfile.readline(65537)
            if len(raw) > 65536:
                raise ValueError("control message exceeds 64 KiB")
            request = json.loads(raw)
            operation = request["op"]
            if operation == "identity":
                with owner.lock:
                    if IDENTITY.exists() and json.loads(IDENTITY.read_text()) != request["binding"]:
                        raise ValueError("provider identity is already assigned")
                    if not IDENTITY.exists():
                        IDENTITY.write_text(json.dumps(request["binding"], sort_keys=True))
                        IDENTITY.chmod(0o444)
                result = owner.status()
            elif operation == "status":
                result = owner.status()
            elif operation == "stop-and-observe":
                result = owner.stop(request.get("expected_launch_id"))
            elif operation == "launch":
                process = owner.start(request)
                self.wfile.write(b'{"ok":true}\n')
                self.wfile.flush()

                def output() -> None:
                    """Relay stdout without parsing the native protocol."""
                    try:
                        while data := os.read(process.stdout.fileno(), 65536):
                            self.connection.sendall(data)
                    except OSError:
                        pass
                    finally:
                        try:
                            self.connection.shutdown(socket.SHUT_WR)
                        except OSError:
                            pass

                pump = threading.Thread(target=output, daemon=True)
                pump.start()
                try:
                    while data := self.rfile.read1(65536):
                        try:
                            process.stdin.write(data)
                            process.stdin.flush()
                        except OSError:
                            break
                finally:
                    try:
                        process.stdin.close()
                    except OSError:
                        pass
                    owner.stop()
                    pump.join(timeout=1)
                    with owner.lock:
                        owner.attached = False
                return
            else:
                raise ValueError("unsupported local control operation")
            response = {"ok": True, "result": result}
        except Exception as error:
            response = {"ok": False, "error": str(error)}
        self.wfile.write(json.dumps(response).encode() + b"\n")
        self.wfile.flush()


class Server(socketserver.ThreadingUnixStreamServer):
    """Keep the native owner alive until the harness deletes its container."""

    daemon_threads = True

    def __init__(self, owner: NativeOwner | None = None) -> None:
        """Prepare fresh writable paths and the root-owned control socket."""
        Path("/workspace/home/.claude").mkdir(parents=True, exist_ok=True)
        for path in ("/workspace", "/workspace/home", "/workspace/home/.claude"):
            os.chown(path, 1000, 1000)
        self.owner = owner if owner is not None else NativeOwner()
        super().__init__(SOCKET, Handler)
        os.chmod(SOCKET, 0o600)
