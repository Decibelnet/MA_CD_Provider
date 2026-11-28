"""Standalone metadata query ownership tests."""
import asyncio
import importlib
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch

package = types.ModuleType("cd_drive_test")
package.__path__ = [str(Path(__file__).resolve().parents[1] / "audio_cd")]
sys.modules[package.__name__] = package
module = importlib.import_module("cd_drive_test.drive")


class FakeProcess:
    def __init__(self, code=0, blocked=False):
        self.code = code
        self.returncode = None
        self.ready = asyncio.Event()
        self.entered = asyncio.Event()
        self.terminated = asyncio.Event()
        self.defer_exit = False
        if not blocked:
            self.ready.set()

    async def communicate(self):
        self.entered.set()
        await self.ready.wait()
        if self.returncode is None:
            self.returncode = self.code
        return b"TOC", None

    def terminate(self):
        self.terminated.set()
        if not self.defer_exit:
            self.returncode = -15
            self.ready.set()

    def kill(self):
        self.returncode = -9
        self.ready.set()

    async def wait(self):
        await self.ready.wait()
        return self.returncode


class DriveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.gate = module.DriveAccessCoordinator()
        self.drive = module.CDDrive("fake", coordinator=self.gate)
        self.spawn = AsyncMock()
        patcher = patch.object(module.asyncio, "create_subprocess_exec", self.spawn)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def available(self):
        token = await asyncio.wait_for(self.gate.acquire_reader(), 1)
        self.gate.release(token)

    async def test_success(self):
        self.spawn.return_value = FakeProcess()
        self.assertEqual(await self.drive.query(), "TOC")
        await self.available()

    async def test_skip_during_extraction(self):
        token = await self.gate.acquire_reader()
        self.assertIsNone(await self.drive.query())
        self.spawn.assert_not_called()
        self.gate.release(token)

    async def test_queries_serialize(self):
        first = FakeProcess(blocked=True)
        second = FakeProcess()
        self.spawn.side_effect = [first, second]
        a = asyncio.create_task(self.drive.query())
        await asyncio.wait_for(first.entered.wait(), 1)
        b = asyncio.create_task(self.drive.query())
        await asyncio.sleep(0)
        self.assertEqual(self.spawn.call_count, 1)
        first.ready.set()
        self.assertEqual(await asyncio.wait_for(asyncio.gather(a, b), 1), ["TOC", "TOC"])
        await self.available()

    async def test_reader_waits(self):
        proc = FakeProcess(blocked=True)
        self.spawn.return_value = proc
        query = asyncio.create_task(self.drive.query())
        await asyncio.wait_for(proc.entered.wait(), 1)
        reader = asyncio.create_task(self.gate.acquire_reader())
        await asyncio.sleep(0)
        self.assertFalse(reader.done())
        proc.ready.set()
        await query
        token = await asyncio.wait_for(reader, 1)
        self.assertEqual(proc.returncode, 0)
        self.gate.release(token)

    async def test_nonzero_exit(self):
        self.spawn.return_value = FakeProcess(code=1)
        with self.assertRaises(module.DriveError):
            await self.drive.query()
        await self.available()

    async def test_missing_executable(self):
        self.spawn.side_effect = FileNotFoundError()
        with self.assertRaises(module.DriveError):
            await self.drive.query()
        await self.available()

    async def test_cancel_query(self):
        proc = FakeProcess(blocked=True)
        self.spawn.return_value = proc
        query = asyncio.create_task(self.drive.query())
        await asyncio.wait_for(proc.entered.wait(), 1)
        query.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await query
        self.assertEqual(proc.returncode, -15)
        await self.available()

    async def test_cancel_startup(self):
        proc = FakeProcess(blocked=True)
        entered = asyncio.Event()
        proceed = asyncio.Event()

        async def spawn(*args, **kwargs):
            entered.set()
            await proceed.wait()
            return proc

        self.spawn.side_effect = spawn
        query = asyncio.create_task(self.drive.query())
        await asyncio.wait_for(entered.wait(), 1)
        query.cancel()
        await asyncio.sleep(0)
        self.assertFalse(query.done())
        proceed.set()
        with self.assertRaises(asyncio.CancelledError):
            await query
        self.assertEqual(proc.returncode, -15)
        await self.available()

    async def test_repeated_cancellation(self):
        proc = FakeProcess(blocked=True)
        proc.defer_exit = True
        self.spawn.return_value = proc
        query = asyncio.create_task(self.drive.query())
        reader = None
        try:
            await asyncio.wait_for(proc.entered.wait(), 1)
            query.cancel()
            await asyncio.wait_for(proc.terminated.wait(), 1)
            for _ in range(3):
                query.cancel()
                await asyncio.sleep(0)
                self.assertFalse(query.done())
            reader = asyncio.create_task(self.gate.acquire_reader())
            await asyncio.sleep(0)
            self.assertFalse(reader.done())
        finally:
            proc.returncode = -15
            proc.ready.set()
            await asyncio.gather(query, return_exceptions=True)
            if reader is not None:
                token = await asyncio.wait_for(reader, 1)
                self.gate.release(token)
            await asyncio.wait_for(self.available(), 1)
        self.assertTrue(query.cancelled())
        self.assertEqual(proc.returncode, -15)

    async def test_repeated_cancellation_during_query_startup(self):
        proc = FakeProcess(blocked=True)
        entered = asyncio.Event()
        proceed = asyncio.Event()

        async def spawn(*args, **kwargs):
            entered.set()
            await proceed.wait()
            return proc

        self.spawn.side_effect = spawn
        query = asyncio.create_task(self.drive.query())
        reader = None
        try:
            await asyncio.wait_for(entered.wait(), 1)
            query.cancel()
            await asyncio.sleep(0)
            for _ in range(3):
                query.cancel()
                await asyncio.sleep(0)
                self.assertFalse(query.done())
            reader = asyncio.create_task(self.gate.acquire_reader())
            await asyncio.sleep(0)
            self.assertFalse(reader.done())
        finally:
            proceed.set()
            await asyncio.gather(query, return_exceptions=True)
            if reader is not None:
                token = await asyncio.wait_for(reader, 1)
                self.gate.release(token)
            await asyncio.wait_for(self.available(), 1)
        self.assertTrue(query.cancelled())
        self.assertEqual(proc.returncode, -15)

    async def test_cleanup_failure_retains_ownership(self):
        proc = FakeProcess(blocked=True)
        self.spawn.return_value = proc

        def fail():
            raise RuntimeError("cleanup failed")

        proc.terminate = fail
        query = asyncio.create_task(self.drive.query())
        await asyncio.wait_for(proc.entered.wait(), 1)
        query.cancel()
        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            await query
        reader = asyncio.create_task(self.gate.acquire_reader())
        await asyncio.sleep(0)
        self.assertFalse(reader.done())
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        proc.ready.set()

    async def test_reserved_query_retains_token(self):
        token = await self.gate.acquire_reservation()
        self.spawn.return_value = FakeProcess()
        self.assertEqual(await self.drive.query(reservation=token), "TOC")
        self.assertIsNone(await self.drive.query())
        self.spawn.assert_awaited_once()
        self.gate.promote_reservation(token)
        self.gate.release(token)
        await self.available()

    async def test_invalid_reservation_rejected(self):
        token = await self.gate.acquire_reservation()
        with self.assertRaises(RuntimeError):
            await self.drive.query(reservation=object())
        self.gate.promote_reservation(token)
        with self.assertRaises(RuntimeError):
            await self.drive.query(reservation=token)
        self.gate.release(token)
        with self.assertRaises(RuntimeError):
            await self.drive.query(reservation=token)
        with self.assertRaises(RuntimeError):
            await module.CDDrive("fake").query(reservation=token)
        self.spawn.assert_not_called()

    async def test_reserved_query_blocks_release_promotion_and_overlap(self):
        token = await self.gate.acquire_reservation()
        proc = FakeProcess(blocked=True)
        self.spawn.return_value = proc
        task = asyncio.create_task(self.drive.query(reservation=token))
        try:
            await asyncio.wait_for(proc.entered.wait(), 1)
            with self.assertRaises(RuntimeError):
                self.gate.release(token)
            with self.assertRaises(RuntimeError):
                self.gate.promote_reservation(token)
            with self.assertRaises(RuntimeError):
                await self.drive.query(reservation=token)
            self.assertIsNone(await self.drive.query())
            self.spawn.assert_awaited_once()
        finally:
            proc.ready.set()
            await task
            self.gate.release(token)

    async def test_reserved_query_nonzero_exit(self):
        token = await self.gate.acquire_reservation()
        self.spawn.return_value = FakeProcess(code=1)
        with self.assertRaises(module.DriveError):
            await self.drive.query(reservation=token)
        self.assertIsNone(await self.drive.query())
        self.gate.release(token)
        await self.available()

    async def test_reserved_query_missing_executable(self):
        token = await self.gate.acquire_reservation()
        self.spawn.side_effect = FileNotFoundError()
        with self.assertRaises(module.DriveError):
            await self.drive.query(reservation=token)
        self.gate.release(token)
        await self.available()

    async def test_reserved_query_repeated_cancellation(self):
        token = await self.gate.acquire_reservation()
        proc = FakeProcess(blocked=True)
        proc.defer_exit = True
        self.spawn.return_value = proc
        task = asyncio.create_task(self.drive.query(reservation=token))
        try:
            await asyncio.wait_for(proc.entered.wait(), 1)
            task.cancel()
            await asyncio.wait_for(proc.terminated.wait(), 1)
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            with self.assertRaises(RuntimeError):
                self.gate.release(token)
            with self.assertRaises(RuntimeError):
                self.gate.promote_reservation(token)
        finally:
            proc.returncode = -15
            proc.ready.set()
            await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(task.cancelled())
        self.gate.release(token)
        await self.available()

    async def test_reserved_query_cancelled_startup(self):
        token = await self.gate.acquire_reservation()
        proc = FakeProcess(blocked=True)
        entered = asyncio.Event()
        proceed = asyncio.Event()

        async def spawn(*args, **kwargs):
            entered.set()
            await proceed.wait()
            return proc

        self.spawn.side_effect = spawn
        task = asyncio.create_task(self.drive.query(reservation=token))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            with self.assertRaises(RuntimeError):
                self.gate.release(token)
        finally:
            proceed.set()
            await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(task.cancelled())
        self.assertEqual(proc.returncode, -15)
        self.gate.release(token)
        await self.available()

    async def test_reserved_query_cleanup_failure_blocks_release(self):
        token = await self.gate.acquire_reservation()
        proc = FakeProcess(blocked=True)
        self.spawn.return_value = proc

        def fail():
            raise RuntimeError("cleanup failed")

        proc.terminate = fail
        task = asyncio.create_task(self.drive.query(reservation=token))
        await asyncio.wait_for(proc.entered.wait(), 1)
        task.cancel()
        try:
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await task
            with self.assertRaises(RuntimeError):
                self.gate.release(token)
            with self.assertRaises(RuntimeError):
                self.gate.promote_reservation(token)
            self.assertIsNone(await self.drive.query())
        finally:
            proc.ready.set()


    async def check_query_termination(self, *, reserved=False,
                                      fallback=False, confirmed=False):
        token = await self.gate.acquire_reservation() if reserved else None
        proc = FakeProcess(blocked=True)
        killed = asyncio.Event()

        async def communicate():
            proc.entered.set()
            await proc.ready.wait()
            return b"TOC", None

        def terminate():
            proc.terminated.set()
            if not fallback:
                proc.ready.set()

        def kill():
            killed.set()
            if confirmed:
                proc.returncode = -9
            proc.ready.set()

        proc.communicate = communicate
        proc.terminate = terminate
        proc.kill = kill
        self.spawn.return_value = proc
        original_wait_for = asyncio.wait_for

        async def wait_for(awaitable, timeout):
            if fallback and timeout == 2:
                # Cancel only the shield wrapper, as a real timeout would.
                awaitable.cancel()
                raise TimeoutError
            return await original_wait_for(awaitable, timeout)

        reader = None
        query = asyncio.create_task(self.drive.query(reservation=token))
        try:
            await original_wait_for(proc.entered.wait(), 1)
            owner = self.gate._owner
            with patch.object(module.asyncio, "wait_for", side_effect=wait_for):
                query.cancel()
                if confirmed:
                    with self.assertRaises(asyncio.CancelledError):
                        await query
                else:
                    with self.assertRaisesRegex(
                        RuntimeError, "termination was not confirmed"
                    ):
                        await query
            self.assertEqual(killed.is_set(), fallback)
            if confirmed:
                self.assertEqual(proc.returncode, -9)
                await self.available()
            else:
                self.assertIsNone(proc.returncode)
                self.assertIs(self.gate._owner, owner)
                reader = asyncio.create_task(self.gate.acquire_reader())
                await asyncio.sleep(0)
                self.assertFalse(reader.done())
                if reserved:
                    with self.assertRaises(RuntimeError):
                        self.gate.release(token)
                    with self.assertRaises(RuntimeError):
                        self.gate.promote_reservation(token)
                    with self.assertRaises(RuntimeError):
                        await self.drive.query(reservation=token)
                    self.assertIsNone(await self.drive.query())
            self.spawn.assert_awaited_once()
        finally:
            proc.ready.set()
            if reader is not None:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
            await asyncio.gather(query, return_exceptions=True)

    async def test_unconfirmed_query_termination(self):
        await self.check_query_termination()

    async def test_unconfirmed_reserved_query_termination(self):
        await self.check_query_termination(reserved=True)

    async def test_query_kill_fallback_confirmed(self):
        await self.check_query_termination(fallback=True, confirmed=True)

    async def test_query_kill_fallback_unconfirmed(self):
        await self.check_query_termination(fallback=True)
