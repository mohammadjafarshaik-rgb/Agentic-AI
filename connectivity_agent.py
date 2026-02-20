"""
Connectivity Agent: Ensures the application runs 24/7 by continuously
monitoring health endpoints and gathering telemetry from sources.
"""

import asyncio
import time
from collections import deque
from datetime import datetime
from typing import Any, Dict, List, Optional

import aiohttp

from core.base import BaseAgent, MessageBus, MessageType, Message


class ConnectivityAgent(BaseAgent):
    def __init__(self, bus: MessageBus, check_interval: float = 30.0):
        super().__init__("ConnectivityAgent", bus)
        self.check_interval = check_interval
        self._monitored: Dict[str, Dict] = {}          # name → {url, last_status, ...}
        self._telemetry: deque = deque(maxlen=1000)    # rolling telemetry window
        self._running = False

        self.register_handler(MessageType.TASK, self._handle_task)
        self.register_handler(MessageType.QUERY, self._handle_query)

    # ── Public agent interface ────────────────────────────────────────────────

    async def _handle_query(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Connectivity query: {action}")

        if action == "get_health":
            report = await self._get_all_health()
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, report))

        elif action == "get_telemetry":
            limit = msg.payload.get("limit", 100)
            data = list(self._telemetry)[-limit:]
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"telemetry": data}))

        elif action == "ping":
            url = msg.payload.get("url")
            result = await self._check_endpoint(url)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

    async def _handle_task(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Connectivity task: {action}")

        if action == "register_endpoint":
            name = msg.payload["name"]
            url = msg.payload["url"]
            self._monitored[name] = {
                "url": url,
                "last_status": None,
                "last_check": None,
                "failures": 0,
                "registered_at": datetime.now().isoformat(),
            }
            await self.bus.send(msg.reply(self.name, MessageType.RESULT,
                                          {"status": "registered", "name": name}))

        elif action == "deregister_endpoint":
            name = msg.payload["name"]
            self._monitored.pop(name, None)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT,
                                          {"status": "deregistered", "name": name}))

        elif action == "start_monitoring":
            if not self._running:
                self._running = True
                asyncio.create_task(self._monitor_loop())
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "monitoring_started"}))

        elif action == "stop_monitoring":
            self._running = False
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "monitoring_stopped"}))

    # ── Background monitoring loop ────────────────────────────────────────────

    async def _monitor_loop(self):
        self.logger.info("Continuous monitoring started")
        while self._running:
            for name, meta in list(self._monitored.items()):
                result = await self._check_endpoint(meta["url"])
                is_up = result.get("up", False)
                previously_up = meta.get("last_status")

                meta["last_status"] = is_up
                meta["last_check"] = datetime.now().isoformat()
                meta["latency_ms"] = result.get("latency_ms")

                if is_up:
                    meta["failures"] = 0
                else:
                    meta["failures"] = meta.get("failures", 0) + 1
                    self.logger.warning(f"Endpoint DOWN: {name} ({meta['url']}) — failures: {meta['failures']}")

                    # Escalate to orchestration if repeated failures
                    if meta["failures"] >= 3:
                        await self.send("OrchestrationAgent", MessageType.STATUS, {
                            "alert": "endpoint_repeated_failure",
                            "name": name,
                            "url": meta["url"],
                            "failures": meta["failures"],
                        })

                # Record telemetry
                self._telemetry.append({
                    "ts": time.time(),
                    "endpoint": name,
                    "up": is_up,
                    "latency_ms": result.get("latency_ms"),
                })

            await asyncio.sleep(self.check_interval)

    async def _check_endpoint(self, url: str) -> Dict:
        start = time.monotonic()
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    elapsed_ms = (time.monotonic() - start) * 1000
                    return {
                        "url": url,
                        "up": resp.status < 500,
                        "status_code": resp.status,
                        "latency_ms": round(elapsed_ms, 1),
                    }
        except Exception as e:
            elapsed_ms = (time.monotonic() - start) * 1000
            return {"url": url, "up": False, "error": str(e), "latency_ms": round(elapsed_ms, 1)}

    async def _get_all_health(self) -> Dict:
        health = {}
        tasks = {name: self._check_endpoint(meta["url"]) for name, meta in self._monitored.items()}
        results = await asyncio.gather(*tasks.values(), return_exceptions=True)
        for name, result in zip(tasks.keys(), results):
            health[name] = result if not isinstance(result, Exception) else {"up": False, "error": str(result)}
        overall = all(v.get("up") for v in health.values()) if health else True
        return {
            "overall_healthy": overall,
            "endpoints": health,
            "monitored_count": len(self._monitored),
        }
