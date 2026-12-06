from __future__ import annotations

import argparse
import asyncio
from contextlib import suppress
import re

import resp
from store import Store


ARG_COUNTS = {
    b"PING": (0, 1),
    b"ECHO": (1,),
    b"GET": (1,),
    b"SET": (2, 4),
    b"DEL": range(1, resp.MAX_ARGS),
    b"EXISTS": range(1, resp.MAX_ARGS),
    b"EXPIRE": (2,),
    b"PEXPIRE": (2,),
    b"TTL": (1,),
    b"PTTL": (1,),
}


def parse_int(value: bytes) -> int:
    if len(value) <= 20 and re.fullmatch(rb"-?(0|[1-9][0-9]*)", value):
        number = int(value)
        if -(2**63) <= number < 2**63:
            return number
    raise ValueError("value is not an integer or out of range")


def set_value(store: Store, args: list[bytes]) -> bytes:
    key, value = args[:2]
    ttl = None

    if len(args) == 4:
        unit = args[2].upper()
        if unit not in (b"EX", b"PX"):
            return resp.error("syntax error")

        ttl = parse_int(args[3])
        if unit == b"EX":
            ttl *= 1000
        if not 0 < ttl < 2**63:
            return resp.error("invalid expire time")

    store.set(key, value, ttl)
    return b"+OK\r\n"


def execute(store: Store, command: list[bytes]) -> bytes:
    name, *args = command
    name = name.upper()
    counts = ARG_COUNTS.get(name)
    if counts is None:
        return resp.error("unknown command")
    if len(args) not in counts:
        return resp.error("wrong number of arguments")

    if name == b"PING":
        return resp.bulk(args[0]) if args else b"+PONG\r\n"
    if name == b"ECHO":
        return resp.bulk(args[0])
    if name == b"GET":
        return resp.bulk(store.get(args[0]))
    if name == b"SET":
        return set_value(store, args)
    if name == b"DEL":
        return resp.integer(sum(store.delete(key) for key in args))
    if name == b"EXISTS":
        return resp.integer(sum(store.get(key) is not None for key in args))

    if name in (b"EXPIRE", b"PEXPIRE"):
        key, ttl_arg = args
        ttl = parse_int(ttl_arg)
        if name == b"EXPIRE":
            ttl *= 1000
        if ttl >= 2**63:
            return resp.error("invalid expire time")
        return resp.integer(int(store.expire(key, ttl)))

    ttl = store.pttl(args[0])
    if name == b"TTL" and ttl >= 0:
        ttl = (ttl + 500) // 1000
    return resp.integer(ttl)


async def handle_client(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, store: Store
) -> None:
    try:
        while True:
            try:
                command = await resp.read_command(reader)
            except asyncio.IncompleteReadError:
                break
            except (resp.ProtocolError, asyncio.LimitOverrunError):
                writer.write(resp.error("protocol error"))
                await writer.drain()
                break

            try:
                reply = execute(store, command)
            except ValueError as exc:
                reply = resp.error(str(exc))
            writer.write(reply)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()
        with suppress(ConnectionError):
            await writer.wait_closed()


async def start_server(store: Store, host: str, port: int) -> asyncio.Server:
    async def on_connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await handle_client(reader, writer, store)

    return await asyncio.start_server(on_connect, host, port, limit=128)


async def cleanup(store: Store) -> None:
    while True:
        await asyncio.sleep(1)
        store.remove_expired()


async def serve(host: str, port: int) -> None:
    store = Store()
    server = await start_server(store, host, port)
    async with server:
        cleanup_task = asyncio.create_task(cleanup(store))
        try:
            address = server.sockets[0].getsockname()
            print(f"Mini Redis listening on {address[0]}:{address[1]}", flush=True)
            await server.serve_forever()
        finally:
            cleanup_task.cancel()
            with suppress(asyncio.CancelledError):
                await cleanup_task


def main() -> None:
    parser = argparse.ArgumentParser(description="Mini Redis")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    args = parser.parse_args()
    try:
        asyncio.run(serve(args.host, args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
