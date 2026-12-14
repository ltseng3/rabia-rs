#!/usr/bin/env python3
"""An overloaded client group must leave no committed prefix."""
import os
import pathlib
import socket
import struct
import subprocess
import tempfile
import time

from persistent_smoke import SERVER, frame, group, receive, req, result


def main():
    with tempfile.TemporaryDirectory() as directory:
        with socket.socket() as peer, socket.socket() as client:
            for s in (peer, client):
                s.bind(("127.0.0.1", 0))
            peer_port, client_port = (s.getsockname()[1] for s in (peer, client))
        conf = pathlib.Path(directory) / "cluster.conf"
        conf.write_text(f"103158\n12\n127.0.0.1:{peer_port} 127.0.0.1:{client_port}\n")
        env = dict(os.environ, RABIA_ADMISSION_OPERATIONS="2", RABIA_CONSENSUS_BATCH="2",
                   RABIA_BATCH_WAIT_US="1000")
        with subprocess.Popen([SERVER, conf, "0"], env=env) as server:
            try:
                deadline = time.monotonic() + 5
                while True:
                    try:
                        stream = socket.create_connection(("127.0.0.1", client_port), timeout=1)
                        break
                    except ConnectionRefusedError:
                        if time.monotonic() >= deadline or server.poll() is not None:
                            raise
                        time.sleep(.02)

                with stream as client:
                    writes = [req(1, i, 1, i, i) for i in range(1, 4)]
                    client.sendall(frame(struct.pack(">BH", 6, 3)) + b"".join(writes))
                    assert receive(client, 3) == b"\x00\x01\x03"
                    for i in range(1, 4):
                        client.sendall(req(2, i, 0, i))
                        assert result(client) is None

                    assert group(client, writes[:2]) == [None, None]
                    assert group(client, writes[:2]) == [None, None]
                    assert group(client, [req(2, 4, 0, 1), req(2, 5, 0, 2)]) == [1, 2]
                    # A client may finish its request stream and still read the reply.
                    client.sendall(req(2, 6, 0, 2))
                    client.shutdown(socket.SHUT_WR)
                    assert result(client) == 2
                assert server.poll() is None
                print("PASS: group overload rejects the whole attempt, keeps the socket usable, "
                      "and preserves retry results and write-half closure")
            finally:
                server.terminate()
                try:
                    server.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


if __name__ == "__main__":
    main()
