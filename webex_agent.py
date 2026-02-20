"""
Webex Agent: Front-door to the customer. Parses queries, fetches customer
context from DatabaseAgent, and returns responses via Webex Messaging API.
"""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional

import aiohttp

from core.base import BaseAgent, MessageBus, MessageType, Message


class WebexAgent(BaseAgent):
    def __init__(self, bus: MessageBus, bot_token: str = "", webhook_secret: str = ""):
        super().__init__("WebexAgent", bus)
        self.bot_token = bot_token
        self.webhook_secret = webhook_secret
        self._pending_replies: Dict[str, asyncio.Future] = {}

        self.register_handler(MessageType.RESULT, self._handle_result)
        self.register_handler(MessageType.RESPONSE, self._handle_response)
        self.register_handler(MessageType.ERROR, self._handle_error)

    # ── Inbound (from customer / webhook) ─────────────────────────────────────

    async def handle_customer_message(self, customer_id: str, room_id: str,
                                      message: str, session_id: Optional[str] = None) -> str:
        """
        Entry point for a customer message received via Webex webhook.
        Returns the reply string.
        """
        session_id = session_id or f"{customer_id}:{room_id}"
        self.logger.info(f"Customer message [{customer_id}]: {message[:80]}")

        # 1. Persist in DB
        await self.send("DatabaseAgent", MessageType.TASK, {
            "action": "append_session",
            "session_id": session_id,
            "entry": {"role": "user", "text": message, "ts": datetime.now().isoformat()},
        })

        # 2. Fetch customer profile
        customer_fut: asyncio.Future = asyncio.get_event_loop().create_future()
        customer_msg_id = await self.send("DatabaseAgent", MessageType.QUERY, {
            "action": "get_customer",
            "customer_id": customer_id,
        })
        self._pending_replies[customer_msg_id] = customer_fut
        # (result arrives via _handle_result)

        # 3. Build enriched payload and forward to Orchestration
        reply_fut: asyncio.Future = asyncio.get_event_loop().create_future()
        orch_msg_id = await self.send("OrchestrationAgent", MessageType.QUERY, {
            "customer_id": customer_id,
            "session_id": session_id,
            "room_id": room_id,
            "message": message,
        })
        self._pending_replies[orch_msg_id] = reply_fut

        try:
            reply_payload = await asyncio.wait_for(reply_fut, timeout=60)
            reply_text = reply_payload.get("reply", "I'm looking into that for you.")
        except asyncio.TimeoutError:
            reply_text = "I'm sorry, it's taking longer than expected. I'll follow up shortly."

        # 4. Persist bot reply
        await self.send("DatabaseAgent", MessageType.TASK, {
            "action": "append_session",
            "session_id": session_id,
            "entry": {"role": "assistant", "text": reply_text, "ts": datetime.now().isoformat()},
        })

        # 5. Send to Webex room
        await self._send_webex_message(room_id, reply_text)
        return reply_text

    # ── Message handlers ─────────────────────────────────────────────────────

    async def _handle_result(self, msg: Message):
        cid = msg.correlation_id
        if cid and cid in self._pending_replies:
            fut = self._pending_replies.pop(cid)
            if not fut.done():
                fut.set_result(msg.payload)

    async def _handle_response(self, msg: Message):
        await self._handle_result(msg)

    async def _handle_error(self, msg: Message):
        cid = msg.correlation_id
        if cid and cid in self._pending_replies:
            fut = self._pending_replies.pop(cid)
            if not fut.done():
                fut.set_exception(Exception(msg.payload.get("error", "Unknown error")))

    # ── Webex API ────────────────────────────────────────────────────────────

    async def _send_webex_message(self, room_id: str, text: str):
        if not self.bot_token:
            self.logger.info(f"[STUB] Webex message to {room_id}: {text[:80]}")
            return
        url = "https://webexapis.com/v1/messages"
        headers = {"Authorization": f"Bearer {self.bot_token}", "Content-Type": "application/json"}
        payload = {"roomId": room_id, "text": text}
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, headers=headers,
                                        timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status not in (200, 200):
                        self.logger.warning(f"Webex API {resp.status}")
        except Exception as e:
            self.logger.warning(f"Webex send failed: {e}")

    async def list_customer_spaces(self, customer_id: str) -> List[Dict]:
        """List rooms the customer (or bot) is part of."""
        if not self.bot_token:
            return [{"id": "stub-room-1", "title": "Support Channel", "type": "group"}]
        url = f"https://webexapis.com/v1/rooms"
        headers = {"Authorization": f"Bearer {self.bot_token}"}
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers) as resp:
                data = await resp.json()
                return data.get("items", [])

    async def parse_message(self, raw: Dict) -> Dict:
        """Parse raw Webex webhook payload into a structured dict."""
        return {
            "customer_id": raw.get("personEmail", raw.get("personId", "unknown")),
            "room_id": raw.get("roomId", ""),
            "message": raw.get("text", ""),
            "message_id": raw.get("id", ""),
            "created": raw.get("created", ""),
            "is_direct": raw.get("roomType") == "direct",
        }
