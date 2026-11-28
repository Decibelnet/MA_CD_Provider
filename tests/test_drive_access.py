"""Tests for standalone optical drive ownership."""
import asyncio
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "drive_access_test",
    Path(__file__).resolve().parents[1] / "audio_cd" / "drive_access.py",
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
DriveAccessCoordinator = module.DriveAccessCoordinator


class DriveAccessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.gate = DriveAccessCoordinator()

    async def test_query_available(self):
        token = await self.gate.acquire_query()
        self.assertIsNotNone(token)
        self.gate.release(token)
        token = await self.gate.acquire_query()
        self.assertIsNotNone(token)
        self.gate.release(token)

    async def test_query_skips_reader(self):
        reader = await self.gate.acquire_reader()
        self.assertIsNone(await self.gate.acquire_query())
        self.gate.release(reader)
        query = await self.gate.acquire_query()
        self.assertIsNotNone(query)
        self.gate.release(query)

    async def check_waiter(self, owner, acquire):
        task = asyncio.create_task(acquire())
        try:
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            self.gate.release(owner)
            token = await asyncio.wait_for(task, 1)
            self.assertIsNotNone(token)
            self.gate.release(token)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_queries_serialize(self):
        await self.check_waiter(
            await self.gate.acquire_query(), self.gate.acquire_query
        )

    async def test_reader_waits_for_query(self):
        await self.check_waiter(
            await self.gate.acquire_query(), self.gate.acquire_reader
        )

    async def test_readers_serialize(self):
        await self.check_waiter(
            await self.gate.acquire_reader(), self.gate.acquire_reader
        )

    async def test_stale_release_rejected(self):
        old = await self.gate.acquire_reader()
        self.gate.release(old)
        current = await self.gate.acquire_reader()
        with self.assertRaises(RuntimeError):
            self.gate.release(old)
        self.assertIsNone(await self.gate.acquire_query())
        self.gate.release(current)
        with self.assertRaises(RuntimeError):
            self.gate.release(current)

    async def test_cancelled_waiters_do_not_claim(self):
        owner = await self.gate.acquire_query()
        tasks = [
            asyncio.create_task(self.gate.acquire_reader()),
            asyncio.create_task(self.gate.acquire_query()),
        ]
        await asyncio.sleep(0)
        for task in tasks:
            self.assertFalse(task.done())
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        self.assertTrue(all(isinstance(r, asyncio.CancelledError) for r in results))
        self.gate.release(owner)
        token = await asyncio.wait_for(self.gate.acquire_reader(), 1)
        self.gate.release(token)

    async def test_competing_requests_never_overlap(self):
        active = 0
        completed = 0

        async def worker(acquire):
            nonlocal active, completed
            token = await acquire()
            if token is None:
                return
            try:
                active += 1
                self.assertEqual(active, 1)
                await asyncio.sleep(0)
                completed += 1
            finally:
                active -= 1
                self.gate.release(token)

        await asyncio.wait_for(asyncio.gather(*(
            worker(self.gate.acquire_reader if i % 2 else self.gate.acquire_query)
            for i in range(20)
        )), 2)
        self.assertEqual(active, 0)
        self.assertGreaterEqual(completed, 10)

    async def test_reservation_available(self):
        token = await self.gate.acquire_reservation()
        self.assertIsNotNone(token)
        self.gate.release(token)

    async def test_reservation_waits_for_query(self):
        await self.check_waiter(
            await self.gate.acquire_query(), self.gate.acquire_reservation
        )

    async def test_reservation_waits_for_reader(self):
        await self.check_waiter(
            await self.gate.acquire_reader(), self.gate.acquire_reservation
        )

    async def test_query_skips_reservation(self):
        token = await self.gate.acquire_reservation()
        try:
            self.assertIsNone(await self.gate.acquire_query())
        finally:
            self.gate.release(token)

    async def test_promotion_preserves_token(self):
        token = await self.gate.acquire_reservation()
        self.gate.promote_reservation(token)
        self.assertIsNone(await self.gate.acquire_query())
        self.gate.release(token)
        query = await self.gate.acquire_query()
        self.assertIsNotNone(query)
        self.gate.release(query)

    async def test_promotion_does_not_unblock_waiters(self):
        token = await self.gate.acquire_reservation()
        tasks = [
            asyncio.create_task(self.gate.acquire_reader()),
            asyncio.create_task(self.gate.acquire_reservation()),
        ]
        try:
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in tasks))
            self.gate.promote_reservation(token)
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in tasks))
            self.assertIsNone(await self.gate.acquire_query())
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.gate.release(token)

    async def test_invalid_and_duplicate_promotion(self):
        token = await self.gate.acquire_reservation()
        with self.assertRaises(RuntimeError):
            self.gate.promote_reservation(object())
        self.gate.promote_reservation(token)
        with self.assertRaises(RuntimeError):
            self.gate.promote_reservation(token)
        self.gate.release(token)
        query = await self.gate.acquire_query()
        with self.assertRaises(RuntimeError):
            self.gate.promote_reservation(query)
        self.gate.release(query)
        with self.assertRaises(RuntimeError):
            self.gate.promote_reservation(token)

    async def test_reservation_cancellation_and_release(self):
        owner = await self.gate.acquire_reservation()
        waiter = asyncio.create_task(self.gate.acquire_reservation())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        self.gate.release(owner)

        acquired = asyncio.Event()

        async def worker():
            token = await self.gate.acquire_reservation()
            try:
                acquired.set()
                await asyncio.Event().wait()
            finally:
                self.gate.release(token)

        task = asyncio.create_task(worker())
        try:
            await asyncio.wait_for(acquired.wait(), 1)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        query = await asyncio.wait_for(self.gate.acquire_query(), 1)
        self.assertIsNotNone(query)
        self.gate.release(query)

    async def test_reader_reservation_round_trip(self):
        token = await self.gate.acquire_reader()
        self.gate.reserve_reader(token)
        self.gate.validate_reservation(token)
        self.assertIsNone(await self.gate.acquire_query())
        self.gate.begin_reservation_query(token)
        self.gate.finish_reservation_query(token)
        self.gate.promote_reservation(token)
        self.assertIsNone(await self.gate.acquire_query())
        self.gate.release(token)
        query = await self.gate.acquire_query()
        self.assertIsNotNone(query)
        self.gate.release(query)

    async def test_reader_reservation_rejects_invalid_transitions(self):
        token = await self.gate.acquire_reader()
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(object())
        self.gate.reserve_reader(token)
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(token)
        self.gate.release(token)
        query = await self.gate.acquire_query()
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(query)
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(token)
        self.gate.release(query)
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(token)

    async def test_reader_reservation_keeps_waiters_blocked(self):
        token = await self.gate.acquire_reader()
        tasks = [
            asyncio.create_task(self.gate.acquire_reader()),
            asyncio.create_task(self.gate.acquire_reservation()),
        ]
        try:
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in tasks))
            self.gate.reserve_reader(token)
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in tasks))
            self.assertIsNone(await self.gate.acquire_query())
            self.gate.promote_reservation(token)
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in tasks))
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.gate.release(token)
        await self.check_waiter(
            await self.gate.acquire_reader(), self.gate.acquire_reservation
        )

    async def test_reader_reservation_query_guard(self):
        token = await self.gate.acquire_reader()
        self.gate.reserve_reader(token)
        self.gate.begin_reservation_query(token)
        with self.assertRaises(RuntimeError):
            self.gate.release(token)
        with self.assertRaises(RuntimeError):
            self.gate.promote_reservation(token)
        with self.assertRaises(RuntimeError):
            self.gate.reserve_reader(token)
        self.gate.finish_reservation_query(token)
        self.gate.promote_reservation(token)
        self.gate.release(token)
