# SPDX-License-Identifier: MIT
"""Check object delivery through a UDP source port change against a two-shard Relay."""

import argparse
import asyncio
import socket


def peer_shard(ip, port):
    result = 2166136261
    for byte in socket.inet_aton(ip) + port.to_bytes(2, "big"):
        result = ((result ^ byte) * 16777619) & 0xffffffff
    return result % 2


class ServerPath(asyncio.DatagramProtocol):
    def __init__(self, proxy, peer):
        self.proxy = proxy
        self.peer = peer

    def datagram_received(self, data, _):
        self.proxy.listener.sendto(data, self.peer)


class Proxy(asyncio.DatagramProtocol):
    def __init__(self, port):
        self.port = port
        self.paths = {}
        self.rebound = {}

    def connection_made(self, transport):
        self.listener = transport

    async def run_path(self, peer, queue):
        loop = asyncio.get_running_loop()
        path = None
        old_port = None
        short_packets = 0
        try:
            while True:
                data = await queue.get()
                if len(data) >= 13 and data[0] & 0xc0 == 0x40 and data[2] == 0xa5:
                    short_packets += 1
                if path is None or (short_packets >= 30 and old_port is None):
                    if path:
                        old_port = path.get_extra_info("sockname")[1]
                    while True:
                        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                        sock.bind(("127.0.0.1", 0))
                        port = sock.getsockname()[1]
                        # Flip the peer-hash shard used for a two-owner deployment.
                        if old_port is None or peer_shard("127.0.0.1", port) != peer_shard("127.0.0.1", old_port):
                            break
                        sock.close()
                    sock.connect(("127.0.0.1", self.port))
                    new_path, _ = await loop.create_datagram_endpoint(lambda: ServerPath(self, peer), sock=sock)
                    if path:
                        path.close()
                        self.rebound[peer] = (old_port, port)
                    path = new_path
                path.sendto(data)
        finally:
            if path:
                path.close()

    def datagram_received(self, data, peer):
        if peer not in self.paths:
            queue = asyncio.Queue()
            self.paths[peer] = queue, asyncio.create_task(self.run_path(peer, queue))
        self.paths[peer][0].put_nowait(data)


async def check(args):
    proxy = Proxy(args.port)
    listener, _ = await asyncio.get_running_loop().create_datagram_endpoint(
        lambda: proxy, local_addr=("127.0.0.1", 0))
    port = listener.get_extra_info("sockname")[1]
    flags = ["-w"] if args.webtransport else []
    try:
        process = await asyncio.create_subprocess_exec(
            args.client, *flags, "-a", "127.0.0.1", "-p", str(port), "-d", "8")
        try:
            status = await asyncio.wait_for(process.wait(), 40)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        if status or len(proxy.paths) != 2 or proxy.rebound.keys() != proxy.paths.keys():
            raise RuntimeError(f"client={status}, clients={len(proxy.paths)}, rebound={proxy.rebound}")
        print(f"Source-port changes during verified transfer: {proxy.rebound}")
    finally:
        listener.close()
        for _, task in proxy.paths.values():
            task.cancel()
        await asyncio.gather(*(task for _, task in proxy.paths.values()), return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", required=True)
    parser.add_argument("--port", required=True, type=int, help="UDP port of a two-shard Relay")
    parser.add_argument("--webtransport", action="store_true")
    asyncio.run(check(parser.parse_args()))
