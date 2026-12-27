"""Cancellation fixtures for public transport ownership; no external network."""
from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from apex_intel.feeds.common import public_websocket


class PendingConnection:
    def __init__(self):
        self.entered = asyncio.Event()
        self.response = asyncio.get_running_loop().create_future()
        self.closed = 0

    async def __aenter__(self):
        self.entered.set()
        await self.response
        return self

    async def __aexit__(self, *exc):
        self.closed += 1


class PublicTransportLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_during_opening_finishes_handshake_and_closes_socket(self):
        connection = PendingConnection()
        body_entered = False

        async def collect():
            nonlocal body_entered
            async with public_websocket("wss://fixture.invalid", open_timeout=12):
                body_entered = True

        with patch("apex_intel.feeds.common.websockets.connect", return_value=connection):
            task = asyncio.create_task(collect())
            await connection.entered.wait()
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(connection.response.cancelled())
            self.assertFalse(task.done())
            connection.response.set_result(None)
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertFalse(body_entered)
        self.assertEqual(connection.closed, 1)

    async def test_cancelled_opening_failure_is_consumed_without_entering_body(self):
        connection = PendingConnection()

        async def collect():
            async with public_websocket("wss://fixture.invalid", open_timeout=12):
                self.fail("A cancelled collector must never start receiving")

        with patch("apex_intel.feeds.common.websockets.connect", return_value=connection):
            task = asyncio.create_task(collect())
            await connection.entered.wait()
            task.cancel()
            await asyncio.sleep(0)
            connection.response.set_exception(TimeoutError("Fixture opening deadline"))
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(connection.closed, 0)

    async def test_cancel_while_receiving_closes_owned_connection(self):
        connection = PendingConnection()
        connection.response.set_result(None)
        receiving = asyncio.Event()

        async def collect():
            async with public_websocket("wss://fixture.invalid", open_timeout=12):
                receiving.set()
                await asyncio.Event().wait()

        with patch("apex_intel.feeds.common.websockets.connect", return_value=connection):
            task = asyncio.create_task(collect())
            await receiving.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(connection.closed, 1)


if __name__ == "__main__":
    unittest.main()
