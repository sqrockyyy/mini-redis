import asyncio
import unittest

from server import start_server
from store import Store


def request(*args: bytes) -> bytes:
    return f"*{len(args)}\r\n".encode() + b"".join(
        f"${len(arg)}\r\n".encode() + arg + b"\r\n" for arg in args
    )


class ServerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now = 0
        store = Store(clock=lambda: self.now)
        server = await start_server(store, "127.0.0.1", 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.port = server.sockets[0].getsockname()[1]
        self.reader, self.writer = await self.connect()

    async def connect(self):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        self.addAsyncCleanup(writer.wait_closed)
        self.addCleanup(writer.close)
        return reader, writer

    async def exchange(self, data, expected):
        self.writer.write(data)
        await self.writer.drain()
        reply = await asyncio.wait_for(self.reader.readexactly(len(expected)), 2)
        self.assertEqual(reply, expected)

    async def test_pipeline_with_binary_and_empty_values(self):
        data = (
            request(b"set", b"a", b"\x00\r\n")
            + request(b"SET", b"b", b"")
            + request(b"GET", b"a")
            + request(b"GET", b"b")
            + request(b"EXISTS", b"a", b"b", b"a", b"missing")
            + request(b"DEL", b"a", b"a", b"b")
            + request(b"GET", b"a")
        )
        await self.exchange(data, b"+OK\r\n+OK\r\n$3\r\n\x00\r\n\r\n$0\r\n\r\n:3\r\n:2\r\n$-1\r\n")

    async def test_fragmented_request_and_shared_store(self):
        data = request(b"SET", b"key", b"value")
        self.writer.write(data[:-3])
        await self.writer.drain()

        reader, writer = await self.connect()
        writer.write(request(b"PING", b"alive"))
        await writer.drain()
        self.assertEqual(await asyncio.wait_for(reader.readexactly(11), 2), b"$5\r\nalive\r\n")

        await self.exchange(data[-3:], b"+OK\r\n")
        writer.write(request(b"GET", b"key"))
        await writer.drain()
        self.assertEqual(await asyncio.wait_for(reader.readexactly(11), 2), b"$5\r\nvalue\r\n")

    async def test_ttl_commands(self):
        data = (
            request(b"SET", b"key", b"value", b"EX", b"2")
            + request(b"TTL", b"key")
            + request(b"PEXPIRE", b"key", b"50")
            + request(b"PTTL", b"key")
        )
        await self.exchange(data, b"+OK\r\n:2\r\n:1\r\n:50\r\n")
        self.now = 50
        await self.exchange(request(b"GET", b"key") + request(b"TTL", b"key"), b"$-1\r\n:-2\r\n")

        data = request(b"SET", b"key", b"value", b"PX", b"25")
        data += request(b"EXPIRE", b"key", b"0") + request(b"GET", b"key")
        await self.exchange(data, b"+OK\r\n:1\r\n$-1\r\n")

    async def test_command_errors_keep_connection_open(self):
        data = (
            request(b"GET")
            + request(b"SET", b"key", b"value", b"PX", b"oops")
            + request(b"missing")
            + request(b"ECHO", b"ok")
        )
        await self.exchange(
            data,
            b"-ERR wrong number of arguments\r\n"
            b"-ERR value is not an integer or out of range\r\n"
            b"-ERR unknown command\r\n$2\r\nok\r\n",
        )

    async def test_protocol_error_closes_connection(self):
        await self.exchange(b"*1\r\n$4\r\nPINGXX", b"-ERR protocol error\r\n")
        self.assertEqual(await asyncio.wait_for(self.reader.read(1), 2), b"")

    async def test_rejects_oversized_bulk_before_reading_body(self):
        await self.exchange(b"*1\r\n$1048577\r\n", b"-ERR protocol error\r\n")
