from __future__ import annotations

import asyncio


MAX_ARGS = 1024
MAX_BULK_SIZE = 1024 * 1024
MAX_COMMAND_SIZE = 2 * MAX_BULK_SIZE
CRLF = b"\r\n"


class ProtocolError(ValueError):
    pass


async def read_size(reader: asyncio.StreamReader, prefix: bytes) -> int:
    line = await reader.readuntil(CRLF)
    digits = line[1:-2]
    if not line.startswith(prefix) or len(digits) > 7 or not digits.isdigit():
        raise ProtocolError("invalid RESP header")
    return int(digits)


async def read_command(reader: asyncio.StreamReader) -> list[bytes]:
    count = await read_size(reader, b"*")
    if not 1 <= count <= MAX_ARGS:
        raise ProtocolError("invalid array size")

    args = []
    total = 0
    for _ in range(count):
        size = await read_size(reader, b"$")
        total += size
        if size > MAX_BULK_SIZE or total > MAX_COMMAND_SIZE:
            raise ProtocolError("request is too large")

        data = await reader.readexactly(size + 2)
        if not data.endswith(CRLF):
            raise ProtocolError("missing CRLF after bulk string")
        args.append(data[:-2])
    return args


def bulk(value: bytes | None) -> bytes:
    if value is None:
        return b"$-1\r\n"
    return f"${len(value)}\r\n".encode() + value + CRLF


def integer(value: int) -> bytes:
    return f":{value}\r\n".encode()


def error(message: str) -> bytes:
    return f"-ERR {message}\r\n".encode()
