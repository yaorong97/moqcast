#!/usr/bin/env python3
"""Unprivileged loopback UDP impairment for real QUIC integration tests.

This is a packet proxy, not a netem replacement: the queue cap is 250 ms,
random loss is seeded, and each client has an independent rate/queue budget.
Only loopback addresses are exposed. No host networking settings are changed.
"""
import argparse
import asyncio
import json
import random
import socket

PROFILES = {
    'clear': {},
    'rate800': {'up_kbps': 800, 'down_kbps': 4000, 'delay_ms': 20},
    'rate400': {'up_kbps': 400, 'down_kbps': 4000, 'delay_ms': 20},
    'loss3': {'loss': 0.03, 'delay_ms': 20},
    'burst': {'burst_period_ms': 1500, 'burst_duration_ms': 200, 'delay_ms': 20},
    'blackout': {'loss': 1},
    'highrtt': {'delay_ms': 150},
    # Flow IDs are assigned by first packet arrival; use the logged address
    # to verify publisher-first startup before calling this subscriber-only.
    'downlink400': {'down_kbps': 400, 'flow': 1, 'delay_ms': 20},
}


class Proxy(asyncio.DatagramProtocol):
    def __init__(self, loop, target):
        self.loop, self.target = loop, target
        self.flows = {}
        self.profile = {}
        self.rng = random.Random(20261031)
        self.pending = set()
        self.generation = 0
        self.stats = {'forwarded': 0, 'dropped': 0}

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        if addr not in self.flows:
            self.flows[addr] = Flow(self, addr, len(self.flows))
            self.loop.create_task(self.flows[addr].connect())
        flow = self.flows[addr]
        if flow.transport is None:
            if len(flow.startup) < 32:
                flow.startup.append(data)
            else:
                self.stats['dropped'] += 1
        else:
            self.forward(flow, data, 'up')

    def forward(self, flow, data, direction):
        p = self.profile if self.profile.get('flow', flow.index) == flow.index else {}
        now = self.loop.time()
        burst = p.get('burst_period_ms', 0)
        if ((burst and (now - self.profile_at) * 1000 % burst < p.get('burst_duration_ms', 0))
                or self.rng.random() < p.get('loss', 0)):
            self.stats['dropped'] += 1
            return
        rate = p.get(direction + '_kbps', 0)
        start = max(now, flow.available[direction])
        duration = len(data) * 8 / (rate * 1000) if rate else 0
        if start + duration - now > 0.250:
            self.stats['dropped'] += 1
            return
        flow.available[direction] = start + duration
        deadline = start + duration + p.get('delay_ms', 0) / 1000
        generation = self.generation
        def deliver():
            self.pending.discard(handle)
            if generation != self.generation:
                return
            if direction == 'up':
                flow.transport.sendto(data)
            else:
                self.transport.sendto(data, flow.addr)
            self.stats['forwarded'] += 1
        handle = self.loop.call_at(deadline, deliver)
        self.pending.add(handle)

    async def control(self, reader, writer):
        try:
            name = (await asyncio.wait_for(reader.readline(), 2)).decode().strip()
            if name != 'stats':
                self.profile = PROFILES[name]
                self.profile_at = self.loop.time()
                self.generation += 1
                for handle in self.pending:
                    handle.cancel()
                self.stats['dropped'] += len(self.pending)
                self.pending.clear()
                for flow in self.flows.values():
                    flow.available = {'up': 0, 'down': 0}
            result = {'profile': self.profile, **self.stats,
                      'flows': {str(f.index): list(f.addr) for f in self.flows.values()}}
        except (KeyError, TimeoutError, UnicodeError):
            result = {'error': 'invalid profile'}
        writer.write((json.dumps(result) + '\n').encode())
        await writer.drain()
        writer.close()
        await writer.wait_closed()


class Flow(asyncio.DatagramProtocol):
    def __init__(self, proxy, addr, index):
        self.proxy, self.addr, self.index = proxy, addr, index
        self.available = {'up': 0, 'down': 0}
        self.transport = None
        self.startup = []

    async def connect(self):
        await self.proxy.loop.create_datagram_endpoint(lambda: self, remote_addr=self.proxy.target)
        for packet in self.startup:
            self.proxy.forward(self, packet, 'up')
        self.startup.clear()

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.proxy.forward(self, data, 'down')


async def serve(args):
    loop = asyncio.get_running_loop()
    proxy = Proxy(loop, ('127.0.0.1', args.target_port))
    proxy.profile_at = loop.time()
    transport, _ = await loop.create_datagram_endpoint(lambda: proxy, local_addr=('127.0.0.1', args.listen_port))
    server = await asyncio.start_server(proxy.control, '127.0.0.1', args.control_port)
    print(json.dumps({'ready': True, 'listen': args.listen_port, 'target': args.target_port}), flush=True)
    try:
        async with server:
            await server.serve_forever()
    finally:
        transport.close()
        for flow in proxy.flows.values():
            if flow.transport:
                flow.transport.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen-port', type=int, default=4445)
    parser.add_argument('--target-port', type=int, default=4443)
    parser.add_argument('--control-port', type=int, default=4446)
    parser.add_argument('--profile', choices=[*PROFILES, 'stats'])
    args = parser.parse_args()
    if args.profile:
        with socket.create_connection(('127.0.0.1', args.control_port), timeout=3) as control:
            control.sendall((args.profile + '\n').encode())
            print(control.makefile().readline().strip())
    else:
        try:
            asyncio.run(serve(args))
        except KeyboardInterrupt:
            pass
