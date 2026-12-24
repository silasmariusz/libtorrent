"""Runs with Deluge's own Python inside its root folder: one JSON line [method, args, kwargs] in, one JSON line out.
The daemon speaks rencode over TLS behind a five-byte header (deluge/transfer.py)."""
import json
import socket
import ssl
import struct
import sys
import zlib

import rencode

context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
context.check_hostname = False
context.verify_mode = ssl.CERT_NONE
connection = context.wrap_socket(socket.create_connection(("127.0.0.1", int(sys.argv[1]))))
number = 0


def read(length):
    data = b""
    while len(data) < length:
        chunk = connection.recv(length - len(data))
        if not chunk:
            sys.exit(1)
        data += chunk
    return data


def call(method, args, kwargs):
    global number
    number += 1
    body = zlib.compress(rencode.dumps([[number, method, args, kwargs]]))
    connection.sendall(struct.pack("!BI", 1, len(body)) + body)
    while True:
        _, length = struct.unpack("!BI", read(5))
        answer = rencode.loads(zlib.decompress(read(length)), decode_utf8=True)
        if answer[0] == 3 or answer[1] != number:
            continue
        return {"result": answer[2]} if answer[0] == 1 else {"error": str(answer[2:5])[:500]}


call("daemon.login", ["bench", "bench"], {"client_version": "2.2.0"})
for line in sys.stdin:
    method, args, kwargs = json.loads(line)
    print(json.dumps(call(method, args, kwargs), default=str), flush=True)
