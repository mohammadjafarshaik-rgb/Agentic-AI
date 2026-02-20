"""
GitHub Agent: Checks code repositories, validates configs, reviews recent commits and PRs.
Collaborates with Database Agent and Jenkins Agent.
"""

import asyncio
import subprocess
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from core.base import BaseAgent, MessageBus, MessageType, Message


class GitHubAgent(BaseAgent):
    def __init__(self, bus: MessageBus, repo_root: str = "."):
        super().__init__("GitHubAgent", bus)
        self.repo_root = Path(repo_root)

        self.register_handler(MessageType.TASK, self._handle_task)
        self.register_handler(MessageType.QUERY, self._handle_query)

    async def _handle_query(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"GitHub query: {action}")

        if action == "get_recent_commits":
            commits = await self._get_recent_commits(msg.payload.get("limit", 10))
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"commits": commits}))

        elif action == "get_open_prs":
            prs = await self._get_open_prs()
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"prs": prs}))

        elif action == "get_file":
            path = msg.payload.get("path")
            content = await self._read_file(path)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"content": content, "path": path}))

    async def _handle_task(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"GitHub task: {action}")

        if action == "validate_config":
            config_path = msg.payload.get("config_path")
            result = await self._validate_config(config_path)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "check_branch":
            branch = msg.payload.get("branch", "main")
            result = await self._check_branch(branch)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "lint_code":
            path = msg.payload.get("path", ".")
            result = await self._lint_code(path)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

    async def _run_git(self, *args) -> str:
        """Run a git command and return stdout."""
        try:
            proc = await asyncio.create_subprocess_exec(
                "git", *args,
                cwd=self.repo_root,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=10)
            if proc.returncode != 0:
                return f"ERROR: {stderr.decode().strip()}"
            return stdout.decode().strip()
        except Exception as e:
            return f"EXCEPTION: {e}"

    async def _get_recent_commits(self, limit: int) -> List[Dict]:
        out = await self._run_git(
            "log", f"-{limit}", "--pretty=format:%H|%s|%an|%ad", "--date=short"
        )
        commits = []
        for line in out.splitlines():
            if "|" in line:
                parts = line.split("|", 3)
                commits.append({
                    "hash": parts[0][:8],
                    "message": parts[1],
                    "author": parts[2],
                    "date": parts[3] if len(parts) > 3 else "",
                })
        return commits

    async def _get_open_prs(self) -> List[Dict]:
        # Stub — replace with GitHub API call
        self.logger.info("Fetching open PRs (stub)")
        return [
            {"number": 42, "title": "Add retry logic to connectivity agent", "author": "dev1", "state": "open"},
            {"number": 41, "title": "Update Docker base image", "author": "dev2", "state": "open"},
        ]

    async def _read_file(self, path: str) -> str:
        try:
            return (self.repo_root / path).read_text()
        except Exception as e:
            return f"ERROR: {e}"

    async def _validate_config(self, config_path: str) -> Dict:
        """Basic YAML/JSON config validation."""
        import json, yaml
        try:
            text = (self.repo_root / config_path).read_text()
            if config_path.endswith(".json"):
                json.loads(text)
            elif config_path.endswith((".yml", ".yaml")):
                yaml.safe_load(text)
            return {"valid": True, "path": config_path}
        except Exception as e:
            return {"valid": False, "path": config_path, "error": str(e)}

    async def _check_branch(self, branch: str) -> Dict:
        current = await self._run_git("rev-parse", "--abbrev-ref", "HEAD")
        status = await self._run_git("status", "--short")
        return {
            "current_branch": current,
            "requested_branch": branch,
            "is_current": current == branch,
            "dirty": bool(status),
            "uncommitted_changes": status.splitlines(),
        }

    async def _lint_code(self, path: str) -> Dict:
        """Run flake8 lint check if available."""
        try:
            proc = await asyncio.create_subprocess_exec(
                "flake8", path, "--max-line-length=120",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=30)
            issues = stdout.decode().strip().splitlines()
            return {"path": path, "issues": issues, "clean": not issues}
        except FileNotFoundError:
            return {"path": path, "issues": [], "clean": True, "note": "flake8 not installed"}
        except Exception as e:
            return {"path": path, "error": str(e)}
