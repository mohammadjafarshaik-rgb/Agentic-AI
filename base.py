"""
Core infrastructure for the Multi-Agent System.
Provides base agent class, message bus, and shared utilities.
"""

import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)


class MessageType(Enum):
    QUERY = "query"
    RESPONSE = "response"
    TASK = "task"
    RESULT = "result"
    STATUS = "status"
    ERROR = "error"
    ESCALATE = "escalate"


class AgentStatus(Enum):
    IDLE = "idle"
    BUSY = "busy"
    ERROR = "error"
    OFFLINE = "offline"


@dataclass
class Message:
    id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    sender: str = ""
    recipient: str = ""
    msg_type: MessageType = MessageType.QUERY
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=datetime.now)
    correlation_id: Optional[str] = None  # links replies to original messages

    def reply(self, sender: str, msg_type: MessageType, payload: Dict[str, Any]) -> "Message":
        return Message(
            sender=sender,
            recipient=self.sender,
            msg_type=msg_type,
            payload=payload,
            correlation_id=self.id,
        )


class MessageBus:
    """Central pub/sub message bus for agent communication."""

    def __init__(self):
        self._queues: Dict[str, asyncio.Queue] = {}
        self._log: List[Message] = []
        self.logger = logging.getLogger("MessageBus")

    def register(self, agent_name: str):
        if agent_name not in self._queues:
            self._queues[agent_name] = asyncio.Queue()
            self.logger.info(f"Registered agent: {agent_name}")

    async def send(self, message: Message):
        self._log.append(message)
        recipient = message.recipient
        if recipient not in self._queues:
            self.logger.warning(f"Unknown recipient: {recipient}")
            return
        await self._queues[recipient].put(message)
        self.logger.debug(f"{message.sender} → {recipient} [{message.msg_type.value}]")

    async def receive(self, agent_name: str, timeout: float = 30.0) -> Optional[Message]:
        try:
            return await asyncio.wait_for(self._queues[agent_name].get(), timeout=timeout)
        except asyncio.TimeoutError:
            return None

    def get_log(self) -> List[Message]:
        return list(self._log)


class BaseAgent:
    """Abstract base class for all agents."""

    def __init__(self, name: str, bus: MessageBus):
        self.name = name
        self.bus = bus
        self.status = AgentStatus.IDLE
        self.logger = logging.getLogger(name)
        self._handlers: Dict[MessageType, Callable] = {}
        bus.register(name)

    def register_handler(self, msg_type: MessageType, handler: Callable):
        self._handlers[msg_type] = handler

    async def send(self, recipient: str, msg_type: MessageType, payload: Dict[str, Any],
                   correlation_id: Optional[str] = None):
        msg = Message(
            sender=self.name,
            recipient=recipient,
            msg_type=msg_type,
            payload=payload,
            correlation_id=correlation_id,
        )
        await self.bus.send(msg)
        return msg.id

    async def run(self):
        self.logger.info(f"Agent started")
        self.status = AgentStatus.IDLE
        while True:
            msg = await self.bus.receive(self.name, timeout=5.0)
            if msg is None:
                continue
            self.status = AgentStatus.BUSY
            handler = self._handlers.get(msg.msg_type)
            if handler:
                try:
                    await handler(msg)
                except Exception as e:
                    self.logger.error(f"Handler error: {e}")
                    await self.send(
                        msg.sender, MessageType.ERROR,
                        {"error": str(e)}, correlation_id=msg.id
                    )
            else:
                self.logger.warning(f"No handler for {msg.msg_type.value}")
            self.status = AgentStatus.IDLE
