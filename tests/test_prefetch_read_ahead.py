import asyncio
import os
import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

with patch.dict(os.environ, {
    "DATABASE": "mongodb://127.0.0.1:1/tracking,mongodb://127.0.0.1:1/storage",
    "API_ID": "1234",
    "API_HASH": "00000000000000000000000000000000",
    "BOT_TOKEN": "1234:test-owner",
}):
    from Backend import db
    from Backend.helper import custom_dl


CHUNK_SIZE = 8
CHUNK_COUNT = 30
CHUNKS = [bytes([index]) * CHUNK_SIZE for index in range(CHUNK_COUNT)]


class PrefetchReadAheadTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        mocks = ExitStack()
        self.addCleanup(mocks.close)
        self.loads = {0: 0}
        mocks.enter_context(patch.object(custom_dl, "work_loads", self.loads))
        mocks.enter_context(patch.object(custom_dl, "client_avg_mbps", {}))
        self.active_streams = mocks.enter_context(patch.object(custom_dl, "ACTIVE_STREAMS", {}))
        mocks.enter_context(patch.object(db, "log_stream_stats", new_callable=AsyncMock))

    async def stream(self, send, parallelism):
        reader = object.__new__(custom_dl.ByteStreamer)
        reader._get_media_session = AsyncMock(return_value=SimpleNamespace(send=send))
        reader._get_location = AsyncMock(return_value=SimpleNamespace(id=1))
        file_id = SimpleNamespace(dc_id=1, media_id=1, file_size=CHUNK_COUNT * CHUNK_SIZE)
        return await reader.prefetch_stream(
            file_id, client_index=0, offset=0, first_part_cut=0, last_part_cut=CHUNK_SIZE,
            part_count=CHUNK_COUNT, chunk_size=CHUNK_SIZE, prefetch=parallelism, parallelism=parallelism,
        )

    async def test_stalled_chunk_leaves_room_to_read_ahead_in_order(self):
        for parallelism, window in ((1, 1), (2, 16), (3, 16), (5, 16)):
            for stalled_chunk in (0, 8):
                with self.subTest(parallelism=parallelism, stalled_chunk=stalled_chunk):
                    await self.check_window(parallelism, window, stalled_chunk)

    async def check_window(self, parallelism, window, stalled_chunk):
        release_stall = asyncio.Event()
        window_filled = asyncio.Event()
        read_past_window = asyncio.Event()
        active_reads = 0
        peak_reads = 0
        delivered = []

        async def send(query):
            nonlocal active_reads, peak_reads
            index = query.offset // CHUNK_SIZE
            active_reads += 1
            peak_reads = max(peak_reads, active_reads)
            try:
                if index == stalled_chunk + window - 1:
                    window_filled.set()
                if index >= stalled_chunk + window and not release_stall.is_set():
                    read_past_window.set()
                if index == stalled_chunk:
                    await release_stall.wait()
                await asyncio.sleep(0)
                return SimpleNamespace(bytes=CHUNKS[index])
            finally:
                active_reads -= 1

        body = await self.stream(send, parallelism)

        async def consume():
            async for chunk in body:
                delivered.append(chunk)

        playback = asyncio.create_task(consume())
        try:
            await asyncio.wait_for(window_filled.wait(), timeout=1)
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(read_past_window.wait(), timeout=0.03)
            self.assertEqual(delivered, CHUNKS[:stalled_chunk])
        finally:
            release_stall.set()
            await asyncio.wait_for(playback, timeout=2)

        self.assertEqual(delivered, CHUNKS)
        self.assertEqual(peak_reads, parallelism)
        self.assertEqual(self.loads[0], 0)

    async def test_cancelling_playback_releases_in_flight_reads(self):
        parallelism = 3
        started = set()
        cancelled = set()
        all_reads_started = asyncio.Event()

        async def send(query):
            index = query.offset // CHUNK_SIZE
            started.add(index)
            if len(started) == parallelism:
                all_reads_started.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cancelled.add(index)
                raise

        body = await self.stream(send, parallelism)
        playback = asyncio.create_task(anext(body))
        try:
            await asyncio.wait_for(all_reads_started.wait(), timeout=1)
        finally:
            playback.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(playback, timeout=1)

        self.assertEqual(cancelled, set(range(parallelism)))
        self.assertEqual(self.loads[0], 0)
        self.assertEqual([entry["status"] for entry in self.active_streams.values()], ["cancelled"])
