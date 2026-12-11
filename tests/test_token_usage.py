import os
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

with patch.dict(os.environ, {
    "DATABASE": "mongodb://127.0.0.1:1/tracking,mongodb://127.0.0.1:1/storage",
    "API_ID": "1234",
    "API_HASH": "00000000000000000000000000000000",
    "BOT_TOKEN": "1234:test-owner",
}):
    from Backend import db
    from Backend.fastapi.security import tokens


class UsageLimitTests(unittest.IsolatedAsyncioTestCase):
    async def limit_for(self, daily_date, monthly_date):
        count = 1024 ** 3
        token = {
            "subscription_exempt": True,
            "limits": {"daily_limit_gb": 1, "monthly_limit_gb": 1},
            "usage": {
                "daily": {"date": daily_date, "bytes": count},
                "monthly": {"month": monthly_date, "bytes": count},
            },
        }
        with (
            patch.object(db, "get_api_token", new=AsyncMock(return_value=token)),
            patch.object(tokens, "datetime") as clock,
        ):
            clock.now.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
            return (await tokens.verify_token("fixture-only"))["limit_exceeded"]

    async def test_old_daily_and_monthly_usage_do_not_block_new_period(self):
        self.assertIsNone(await self.limit_for("2025-12-31", "2025-12"))

    async def test_current_monthly_limit_still_applies_after_the_daily_rollover(self):
        self.assertEqual(await self.limit_for("2025-12-31", "2026-01"), "monthly")

    async def test_current_daily_limit_takes_precedence(self):
        self.assertEqual(await self.limit_for("2026-01-01", "2026-01"), "daily")


class CloudflareUsageBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_partial_write_retries_only_unrecorded_charges(self):
        from fastapi import HTTPException, Response
        from Backend.fastapi.routes import cf_routes

        source = "a" * 32
        body = ('{"source":"' + source + '","sequence":1,"usage":{"a":7,"b":11}}').encode()
        totals = {"a": 0, "b": 0}
        receipts = {}
        fail_b = True

        async def apply(token, delta, *, source, sequence):
            nonlocal fail_b
            if token == "b" and fail_b:
                fail_b = False
                raise RuntimeError("simulated database failure")
            key = (token, source)
            if receipts.get(key, 0) < sequence:
                totals[token] += delta
                receipts[key] = sequence

        with (
            patch.object(cf_routes, "_verified_body", new=AsyncMock(return_value=(body, None))),
            patch.object(db, "update_token_usage", new=AsyncMock(side_effect=apply)),
        ):
            response = Response()
            with self.assertRaises(HTTPException) as raised:
                await cf_routes.cf_usage_v2(None, response)
            self.assertEqual(raised.exception.status_code, 503)
            self.assertNotIn("x-cf-usage-ack", response.headers)
            self.assertEqual(totals, {"a": 7, "b": 0})
            for _ in range(2):
                response = Response()
                self.assertEqual(await cf_routes.cf_usage_v2(None, response), {"ok": True})
                self.assertEqual(response.headers["x-cf-usage-ack"], source + ":1")
            self.assertEqual(totals, {"a": 7, "b": 11})

    async def test_sequence_receipt_and_quota_are_one_mongo_update(self):
        source = "b" * 32
        collection = AsyncMock()
        with patch.object(db, "dbs", {"tracking": {"api_tokens": collection}}):
            await db.update_token_usage("fixture", 12, source=source, sequence=4)
        collection.update_one.assert_awaited_once()
        query, pipeline = collection.update_one.await_args.args
        receipt = "cf_usage_sequence." + source
        self.assertEqual(query, {"token": "fixture", "$expr": {"$lt": [{"$ifNull": ["$" + receipt, 0]}, 4]}})
        updates = pipeline[0]["$set"]
        self.assertEqual(updates[receipt], 4)
        self.assertEqual(updates["usage.total_bytes"]["$add"][-1], 12)
        self.assertIn("usage.daily", updates)
        self.assertIn("usage.monthly", updates)
