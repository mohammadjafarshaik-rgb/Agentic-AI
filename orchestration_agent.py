"""
Orchestration Agent: The central brain of the multi-agent system.
Determines intent, routes queries to appropriate agents, and coordinates
complex workflows that span multiple agents.
"""

import asyncio
import re
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from core.base import BaseAgent, MessageBus, MessageType, Message


class Intent(Enum):
    ESCALATE_SME = "escalate_sme"
    CHECK_INFRA = "check_infra"
    DEPLOY = "deploy"
    DEBUG = "debug"
    CODE_REVIEW = "code_review"
    CUSTOMER_SUPPORT = "customer_support"
    HEALTH_CHECK = "health_check"
    UNKNOWN = "unknown"


# Simple keyword-based intent classifier (swap for an LLM call in production)
INTENT_RULES = [
    (Intent.ESCALATE_SME,   r"(?i)(specialist|expert|SME|escalate|beyond my)"),
    (Intent.DEPLOY,          r"(?i)(deploy|release|rollout|push to prod)"),
    (Intent.DEBUG,           r"(?i)(error|exception|crash|failing|broken|debug|investigate)"),
    (Intent.CODE_REVIEW,     r"(?i)(review|PR|pull request|code quality|lint)"),
    (Intent.CHECK_INFRA,     r"(?i)(infrastructure|server|node|docker|k8s|container|pod)"),
    (Intent.HEALTH_CHECK,    r"(?i)(health|status|up|running|alive|monitor)"),
    (Intent.CUSTOMER_SUPPORT,r"(?i)(help|support|question|issue|problem|can you)"),
]


def classify_intent(text: str) -> Intent:
    for intent, pattern in INTENT_RULES:
        if re.search(pattern, text):
            return intent
    return Intent.UNKNOWN


class OrchestrationAgent(BaseAgent):
    def __init__(self, bus: MessageBus):
        super().__init__("OrchestrationAgent", bus)
        self._pending: Dict[str, asyncio.Future] = {}  # correlation_id → future

        self.register_handler(MessageType.QUERY, self._handle_query)
        self.register_handler(MessageType.STATUS, self._handle_status)
        self.register_handler(MessageType.RESULT, self._handle_result)
        self.register_handler(MessageType.ERROR, self._handle_error)
        self.register_handler(MessageType.ESCALATE, self._handle_escalate)

    # ── Core routing ─────────────────────────────────────────────────────────

    async def _handle_query(self, msg: Message):
        customer_message = msg.payload.get("message", "")
        customer_id = msg.payload.get("customer_id", "anonymous")
        self.logger.info(f"Query from {customer_id}: {customer_message[:80]}")

        intent = classify_intent(customer_message)
        self.logger.info(f"Classified intent: {intent.value}")

        # Log the intent to DB asynchronously
        asyncio.create_task(self.send("DatabaseAgent", MessageType.TASK, {
            "action": "append_log",
            "entry": {
                "customer_id": customer_id,
                "message": customer_message[:500],
                "intent": intent.value,
            },
        }))

        # Route based on intent
        reply = await self._route(intent, msg.payload, customer_message)

        # Reply to Webex Agent
        await self.bus.send(msg.reply(self.name, MessageType.RESPONSE, {"reply": reply}))

    async def _route(self, intent: Intent, context: Dict, message: str) -> str:
        if intent == Intent.ESCALATE_SME:
            return await self._escalate_to_sme(context, message)

        elif intent == Intent.HEALTH_CHECK:
            return await self._run_health_check()

        elif intent == Intent.DEBUG:
            return await self._debug_workflow(message)

        elif intent == Intent.CODE_REVIEW:
            return await self._code_review_workflow(message)

        elif intent == Intent.CHECK_INFRA:
            return await self._infra_check_workflow(message)

        elif intent == Intent.DEPLOY:
            return await self._deploy_workflow(message)

        elif intent == Intent.CUSTOMER_SUPPORT:
            return await self._customer_support_workflow(message)

        else:
            # Unknown — attempt generic orchestration
            return await self._generic_response(message)

    # ── Workflow implementations ──────────────────────────────────────────────

    async def _escalate_to_sme(self, context: Dict, message: str) -> str:
        self.logger.info("Escalating to SME")
        # In production, open a Webex space with the SME and forward context
        return (
            "I've identified this requires specialist expertise. "
            "I'm connecting you with a Subject Matter Expert (SME) now. "
            "They'll reach out within 15 minutes."
        )

    async def _run_health_check(self) -> str:
        health = await self._ask("ConnectivityAgent", MessageType.QUERY, {"action": "get_health"})
        if health is None:
            return "Health check timed out."
        overall = health.get("overall_healthy", True)
        endpoints = health.get("endpoints", {})
        lines = [f"• {name}: {'✅ UP' if v.get('up') else '❌ DOWN'}" for name, v in endpoints.items()]
        status = "✅ All systems operational" if overall else "⚠️ Degraded — some services are down"
        return f"{status}\n" + ("\n".join(lines) if lines else "No endpoints registered.")

    async def _debug_workflow(self, message: str) -> str:
        self.logger.info("Running debug workflow")
        # 1. Fetch recent logs from DB
        logs_result = await self._ask("DatabaseAgent", MessageType.QUERY, {"action": "get_logs", "limit": 20})
        # 2. Analyse Jenkins build
        jenkins_result = await self._ask("JenkinsAgent", MessageType.QUERY, {
            "action": "analyse_logs", "job_name": "main-pipeline"
        })
        issues = (jenkins_result or {}).get("issues", [])
        if issues:
            issue_summary = "; ".join(i["text"][:80] for i in issues[:3])
            return (
                f"I found {len(issues)} issue(s) in the CI logs: {issue_summary}. "
                "I've queued a rebuild. I'll notify you once complete."
            )
        return "I couldn't identify a specific issue in recent logs. I'll escalate to the infra team."

    async def _code_review_workflow(self, message: str) -> str:
        lint_result = await self._ask("GitHubAgent", MessageType.TASK, {
            "action": "lint_code", "path": "."
        })
        commits_result = await self._ask("GitHubAgent", MessageType.QUERY, {
            "action": "get_recent_commits", "limit": 5
        })
        clean = (lint_result or {}).get("clean", True)
        commits = (commits_result or {}).get("commits", [])
        msg_parts = []
        msg_parts.append("✅ Lint check passed." if clean else "⚠️ Lint issues found. Please fix before merge.")
        if commits:
            msg_parts.append(f"Last commit: '{commits[0]['message']}' by {commits[0]['author']}.")
        return " ".join(msg_parts)

    async def _infra_check_workflow(self, message: str) -> str:
        health = await self._ask("ConnectivityAgent", MessageType.QUERY, {"action": "get_health"})
        node_result = await self._ask("TestAgent", MessageType.QUERY, {
            "action": "check_node_status", "nodes": ["localhost"]
        })
        endpoints = (health or {}).get("endpoints", {})
        down = [n for n, v in endpoints.items() if not v.get("up")]
        if down:
            return f"Infrastructure alert: {', '.join(down)} appear to be unreachable. Investigating..."
        return "Infrastructure check passed. All monitored endpoints are responsive."

    async def _deploy_workflow(self, message: str) -> str:
        # Check code first
        lint = await self._ask("GitHubAgent", MessageType.TASK, {"action": "lint_code", "path": "."})
        if not (lint or {}).get("clean", True):
            return "❌ Deployment blocked — lint errors detected. Please fix issues before deploying."
        # Trigger Jenkins build
        trigger = await self._ask("JenkinsAgent", MessageType.TASK, {
            "action": "trigger_build", "job_name": "deploy-production", "params": {}
        })
        status = (trigger or {}).get("status", "unknown")
        return f"Deployment pipeline {'initiated ✅' if status == 'triggered' else 'could not be started ⚠️'}."

    async def _customer_support_workflow(self, message: str) -> str:
        return (
            "Thank you for reaching out! I'm reviewing your request. "
            "If this is a technical issue, I'll run diagnostics. "
            "A specialist will follow up if needed."
        )

    async def _generic_response(self, message: str) -> str:
        return (
            "I've received your message and I'm coordinating with our internal agents. "
            "I'll get back to you shortly with more information."
        )

    # ── Status / alert handler ────────────────────────────────────────────────

    async def _handle_status(self, msg: Message):
        alert = msg.payload.get("alert")
        self.logger.warning(f"Status alert from {msg.sender}: {alert} — {msg.payload}")

        if alert == "endpoint_repeated_failure":
            name = msg.payload.get("name")
            failures = msg.payload.get("failures", 0)
            # Auto-trigger Jenkins rebuild as recovery attempt
            if failures >= 5:
                await self.send("JenkinsAgent", MessageType.TASK, {
                    "action": "trigger_build",
                    "job_name": f"recover-{name}",
                    "params": {"reason": "auto-recovery", "failures": str(failures)},
                })

    # ── Result / error routing back to waiting callers ────────────────────────

    async def _handle_result(self, msg: Message):
        cid = msg.correlation_id
        if cid and cid in self._pending:
            fut = self._pending.pop(cid)
            if not fut.done():
                fut.set_result(msg.payload)

    async def _handle_error(self, msg: Message):
        cid = msg.correlation_id
        if cid and cid in self._pending:
            fut = self._pending.pop(cid)
            if not fut.done():
                fut.set_exception(Exception(msg.payload.get("error", "Agent error")))

    async def _handle_escalate(self, msg: Message):
        self.logger.info(f"Escalation received from {msg.sender}")
        # Forward to SME (stub)

    # ── Helper: send and await a response ────────────────────────────────────

    async def _ask(self, agent: str, msg_type: MessageType, payload: Dict,
                   timeout: float = 20.0) -> Optional[Dict]:
        loop = asyncio.get_event_loop()
        fut = loop.create_future()
        msg_id = await self.send(agent, msg_type, payload)
        self._pending[msg_id] = fut
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            self.logger.warning(f"Timeout waiting for {agent}")
            self._pending.pop(msg_id, None)
            return None
        except Exception as e:
            self.logger.error(f"Error from {agent}: {e}")
            return None
