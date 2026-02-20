"""
Jenkins Agent: Analyses build/test logs and triggers test jobs when required.
"""

import asyncio
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

import aiohttp

from core.base import BaseAgent, MessageBus, MessageType, Message


class JenkinsAgent(BaseAgent):
    def __init__(self, bus: MessageBus, jenkins_url: str = "http://localhost:8080",
                 username: str = "", api_token: str = ""):
        super().__init__("JenkinsAgent", bus)
        self.jenkins_url = jenkins_url.rstrip("/")
        self.auth = aiohttp.BasicAuth(username, api_token) if username else None

        self.register_handler(MessageType.TASK, self._handle_task)
        self.register_handler(MessageType.QUERY, self._handle_query)

    # ── Handlers ──────────────────────────────────────────────────────────────

    async def _handle_query(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Jenkins query: {action}")

        if action == "get_job_status":
            job = msg.payload.get("job_name")
            result = await self._get_job_status(job)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "get_recent_builds":
            job = msg.payload.get("job_name")
            limit = msg.payload.get("limit", 5)
            result = await self._get_recent_builds(job, limit)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "analyse_logs":
            job = msg.payload.get("job_name")
            build = msg.payload.get("build_number", "lastBuild")
            result = await self._analyse_build_log(job, build)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

    async def _handle_task(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Jenkins task: {action}")

        if action == "trigger_build":
            job = msg.payload.get("job_name")
            params = msg.payload.get("params", {})
            result = await self._trigger_build(job, params)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "trigger_if_failing":
            job = msg.payload.get("job_name")
            result = await self._trigger_if_failing(job)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

    # ── Jenkins API helpers ───────────────────────────────────────────────────

    async def _api_get(self, path: str) -> Optional[Dict]:
        url = f"{self.jenkins_url}{path}"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, auth=self.auth, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    self.logger.warning(f"Jenkins API {resp.status}: {url}")
        except Exception as e:
            self.logger.warning(f"Jenkins unreachable: {e}")
        return None

    async def _api_post(self, path: str, params: Dict = None) -> bool:
        url = f"{self.jenkins_url}{path}"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, auth=self.auth, params=params or {},
                                        timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    return resp.status in (200, 201, 302)
        except Exception as e:
            self.logger.warning(f"Jenkins POST failed: {e}")
        return False

    async def _get_job_status(self, job: str) -> Dict:
        data = await self._api_get(f"/job/{job}/api/json")
        if data:
            return {
                "job": job,
                "color": data.get("color"),
                "last_build": data.get("lastBuild", {}).get("number"),
                "last_success": data.get("lastSuccessfulBuild", {}).get("number"),
                "last_failure": data.get("lastFailedBuild", {}).get("number"),
                "buildable": data.get("buildable"),
            }
        # Stub response if Jenkins not reachable
        return {"job": job, "color": "blue", "note": "stub (Jenkins offline)", "last_build": 42}

    async def _get_recent_builds(self, job: str, limit: int) -> Dict:
        data = await self._api_get(f"/job/{job}/api/json?tree=builds[number,result,duration,timestamp]{{0,{limit}}}")
        if data:
            return {"job": job, "builds": data.get("builds", [])}
        return {"job": job, "builds": [
            {"number": 42, "result": "SUCCESS", "duration": 120000, "timestamp": 1700000000000},
            {"number": 41, "result": "FAILURE", "duration": 45000, "timestamp": 1699900000000},
        ], "note": "stub"}

    async def _analyse_build_log(self, job: str, build) -> Dict:
        url = f"{self.jenkins_url}/job/{job}/{build}/consoleText"
        log_text = ""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, auth=self.auth, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        log_text = await resp.text()
        except Exception:
            log_text = "ERROR: connection refused\nFAILED: test_connectivity\nBuild finished: FAILURE"

        issues = self._parse_log(log_text)
        return {
            "job": job,
            "build": build,
            "issues": issues,
            "log_lines": len(log_text.splitlines()),
            "needs_attention": bool(issues),
        }

    def _parse_log(self, log: str) -> List[Dict]:
        patterns = [
            (r"(?i)error[:\s](.+)", "error"),
            (r"(?i)failed[:\s](.+)", "failure"),
            (r"(?i)exception[:\s](.+)", "exception"),
            (r"(?i)timeout[:\s](.+)", "timeout"),
        ]
        issues = []
        for line_no, line in enumerate(log.splitlines(), 1):
            for pattern, kind in patterns:
                m = re.search(pattern, line)
                if m:
                    issues.append({"line": line_no, "type": kind, "text": m.group(0)[:200]})
                    break
        return issues

    async def _trigger_build(self, job: str, params: Dict) -> Dict:
        if params:
            path = f"/job/{job}/buildWithParameters"
        else:
            path = f"/job/{job}/build"
        ok = await self._api_post(path, params)
        status = "triggered" if ok else "failed_to_trigger"
        self.logger.info(f"Build trigger for {job}: {status}")
        return {"job": job, "status": status, "params": params}

    async def _trigger_if_failing(self, job: str) -> Dict:
        status = await self._get_job_status(job)
        color = status.get("color", "")
        if "red" in color or "aborted" in color:
            trigger = await self._trigger_build(job, {})
            return {**trigger, "reason": "auto-triggered: last build was failing"}
        return {"job": job, "status": "no_action_needed", "color": color}
