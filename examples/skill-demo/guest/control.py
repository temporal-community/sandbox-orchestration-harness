"""Call the fixed guard controls or attach a Docker client to native stdio."""

from __future__ import annotations

import base64
import json
import os
import socket
import sys
import threading


def main() -> None:
    """Expose one control response or transparently relay the native stream."""
    request = json.loads(base64.b64decode(sys.argv[1], validate=True))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.connect("/run/native-demo.sock")
        connection.sendall(json.dumps(request).encode() + b"\n")
        reader = connection.makefile("rb")
        response = json.loads(reader.readline(65537))
        if not response.get("ok"):
            raise RuntimeError(response.get("error", "guard refused request"))
        if request["op"] != "launch":
            print(json.dumps(response["result"], sort_keys=True))
            return

        def send() -> None:
            """Forward native stdin and its end-of-input signal."""
            try:
                while data := os.read(0, 65536):
                    connection.sendall(data)
                connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass

        threading.Thread(target=send, daemon=True).start()
        while data := reader.read1(65536):
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as observer:
        observer.settimeout(15)
        observer.connect("/run/native-demo.sock")
        observer.sendall(json.dumps({"op": "stop-and-observe", "expected_launch_id": request["launch_id"]}).encode() + b"\n")
        final = json.loads(observer.makefile("rb").readline(65537))
        if not final.get("ok"):
            raise RuntimeError(final.get("error", "native exit is unknown"))
        if final["result"]["launch_id"] != request["launch_id"]:
            raise RuntimeError("native exit belongs to another launch")
        code = final["result"]["exit_code"]
        if code is None:
            raise RuntimeError("native exit was not observed")
        if code:
            raise SystemExit(code if code > 0 else 128 - code)


if __name__ == "__main__":
    main()
