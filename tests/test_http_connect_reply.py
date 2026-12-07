import asyncio
import socket
import threading
import time

import pytest

from python_socks._connectors.http_async import HttpAsyncConnector
from python_socks._connectors.http_sync import HttpSyncConnector
from python_socks._protocols.errors import ReplyError
from python_socks.async_.asyncio.v2._stream import AsyncioSocketStream
from python_socks.sync._stream import SyncSocketStream


def test_http_async_connector_reads_until_header_terminator() -> None:
    async def run() -> None:
        async def proxy(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 ")
            await writer.drain()
            await asyncio.sleep(0.02)
            writer.write(b"200 Connection established\r\n")
            await writer.drain()
            await asyncio.sleep(0.02)
            writer.write(b"Proxy-Agent: TestProxy/1.0\r\n\r\n")
            await writer.drain()
            writer.write(b"\x16\x03\x03\x00\x05HELLO")
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(proxy, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                stream = AsyncioSocketStream(asyncio.get_running_loop(), reader, writer)
                reply = await HttpAsyncConnector(None, None, None).connect(
                    stream, "example.com", 443
                )
                assert reply.status_code == 200
                assert await reader.readexactly(10) == b"\x16\x03\x03\x00\x05HELLO"
            finally:
                writer.close()
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(run())


def test_http_sync_connector_reads_until_header_terminator() -> None:
    client_sock, proxy_sock = socket.socketpair()
    try:

        def serve() -> None:
            proxy_sock.recv(4096)
            proxy_sock.sendall(b"HTTP/1.1 200 Connection established\r\n")
            time.sleep(0.02)
            proxy_sock.sendall(b"Proxy-Agent: TestProxy/1.0\r\n\r\n")
            proxy_sock.sendall(b"\x16\x03\x03\x00\x05HELLO")
            proxy_sock.shutdown(socket.SHUT_WR)

        t = threading.Thread(target=serve, daemon=True)
        t.start()
        stream = SyncSocketStream(client_sock)
        reply = HttpSyncConnector(None, None, None).connect(stream, "example.com", 443)
        assert reply.status_code == 200
        assert stream.read_exactly(10) == b"\x16\x03\x03\x00\x05HELLO"
        t.join(timeout=2)
    finally:
        client_sock.close()
        proxy_sock.close()


def test_http_sync_connector_rejects_oversized_header() -> None:
    client_sock, proxy_sock = socket.socketpair()
    t: threading.Thread | None = None
    try:

        def serve() -> None:
            proxy_sock.recv(4096)
            try:
                proxy_sock.sendall(b"A" * (65536 + 16))
            except OSError:
                pass

        t = threading.Thread(target=serve, daemon=True)
        t.start()
        stream = SyncSocketStream(client_sock)
        with pytest.raises(ReplyError, match="too large"):
            HttpSyncConnector(None, None, None).connect(stream, "example.com", 443)
    finally:
        client_sock.close()
        proxy_sock.close()
        if t is not None:
            t.join(timeout=2)
