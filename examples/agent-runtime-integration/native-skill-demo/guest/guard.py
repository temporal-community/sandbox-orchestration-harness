"""Start the shared native process owner as this runtime's PID 1."""

import os
from native_runtime_support.guard import NativeOwner, Server

if __name__ == "__main__":
    if os.getpid() != 1:
        raise RuntimeError("run the guard only as the container's PID 1")
    with Server() as server:
        server.serve_forever()
