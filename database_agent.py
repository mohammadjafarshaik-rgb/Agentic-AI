"""
Database Agent: Maintains customer profiles, working logs, configs, and session history.
Works closely with Webex Agent and GitHub Agent.
"""

import asyncio
import json
from datetime import datetime
from typing import Any, Dict, List, Optional

from core.base import BaseAgent, MessageBus, MessageType, Message


class DatabaseAgent(BaseAgent):
    def __init__(self, bus: MessageBus):
        super().__init__("DatabaseAgent", bus)
        # In-memory stores (replace with real DB in production)
        self._customers: Dict[str, Dict] = {}
        self._logs: List[Dict] = []
        self._configs: Dict[str, Any] = {
            "app_version": "2.4.1",
            "env": "production",
            "max_retries": 3,
            "timeout_seconds": 30,
        }
        self._sessions: Dict[str, List] = {}

        self.register_handler(MessageType.QUERY, self._handle_query)
        self.register_handler(MessageType.TASK, self._handle_task)

    async def _handle_query(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"DB query: {action}")

        if action == "get_customer":
            cid = msg.payload.get("customer_id")
            data = self._customers.get(cid, {})
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"customer": data}))

        elif action == "get_config":
            key = msg.payload.get("key")
            value = self._configs.get(key) if key else self._configs
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"config": value}))

        elif action == "get_logs":
            limit = msg.payload.get("limit", 50)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"logs": self._logs[-limit:]}))

        elif action == "get_session":
            sid = msg.payload.get("session_id")
            history = self._sessions.get(sid, [])
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"history": history}))

    async def _handle_task(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"DB task: {action}")

        if action == "upsert_customer":
            data = msg.payload.get("data", {})
            cid = data.get("customer_id", f"cust_{len(self._customers)+1}")
            self._customers[cid] = {**data, "updated_at": datetime.now().isoformat()}
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "ok", "customer_id": cid}))

        elif action == "append_log":
            entry = msg.payload.get("entry", {})
            entry["timestamp"] = datetime.now().isoformat()
            self._logs.append(entry)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "ok"}))

        elif action == "update_config":
            updates = msg.payload.get("updates", {})
            self._configs.update(updates)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "ok", "config": self._configs}))

        elif action == "append_session":
            sid = msg.payload.get("session_id")
            entry = msg.payload.get("entry")
            if sid not in self._sessions:
                self._sessions[sid] = []
            self._sessions[sid].append(entry)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"status": "ok"}))
