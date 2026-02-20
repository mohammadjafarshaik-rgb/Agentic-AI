"""
Test Agent: Handles tasks Jenkins cannot — node status checks, Docker ops,
image pulling, file presence checks, etc.
"""

import asyncio
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List

from core.base import BaseAgent, MessageBus, MessageType, Message


class TestAgent(BaseAgent):
    def __init__(self, bus: MessageBus):
        super().__init__("TestAgent", bus)
        self.register_handler(MessageType.TASK, self._handle_task)
        self.register_handler(MessageType.QUERY, self._handle_query)

    async def _handle_query(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Test query: {action}")

        if action == "check_node_status":
            nodes = msg.payload.get("nodes", [])
            results = await self._check_nodes(nodes)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"node_statuses": results}))

        elif action == "check_files":
            paths = msg.payload.get("paths", [])
            results = self._check_files(paths)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"file_statuses": results}))

        elif action == "list_docker_images":
            images = await self._list_docker_images()
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, {"images": images}))

    async def _handle_task(self, msg: Message):
        action = msg.payload.get("action")
        self.logger.info(f"Test task: {action}")

        if action == "pull_image":
            image = msg.payload.get("image")
            result = await self._pull_docker_image(image)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "boot_container":
            image = msg.payload.get("image")
            name = msg.payload.get("container_name", "test-container")
            opts = msg.payload.get("options", {})
            result = await self._boot_container(image, name, opts)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "run_docker_command":
            cmd = msg.payload.get("command")
            result = await self._run_docker_command(cmd)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

        elif action == "run_test_suite":
            suite = msg.payload.get("suite", ".")
            result = await self._run_pytest(suite)
            await self.bus.send(msg.reply(self.name, MessageType.RESULT, result))

    # ── Implementations ───────────────────────────────────────────────────────

    async def _run_cmd(self, *args, timeout: float = 30) -> Dict:
        try:
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
            return {
                "returncode": proc.returncode,
                "stdout": stdout.decode().strip(),
                "stderr": stderr.decode().strip(),
                "success": proc.returncode == 0,
            }
        except FileNotFoundError as e:
            return {"returncode": -1, "stdout": "", "stderr": str(e), "success": False}
        except asyncio.TimeoutError:
            return {"returncode": -1, "stdout": "", "stderr": "timeout", "success": False}

    async def _check_nodes(self, nodes: List[str]) -> List[Dict]:
        results = []
        for node in nodes:
            result = await self._run_cmd("ping", "-c", "1", "-W", "2", node)
            results.append({
                "node": node,
                "reachable": result["success"],
                "note": result["stdout"][:100] if result["success"] else result["stderr"][:100],
            })
        return results

    def _check_files(self, paths: List[str]) -> List[Dict]:
        results = []
        for p in paths:
            path = Path(p)
            results.append({
                "path": str(p),
                "exists": path.exists(),
                "is_file": path.is_file(),
                "is_dir": path.is_dir(),
                "size_bytes": path.stat().st_size if path.exists() else None,
            })
        return results

    async def _list_docker_images(self) -> List[Dict]:
        result = await self._run_cmd("docker", "images", "--format",
                                     "{{.Repository}}:{{.Tag}}|{{.ID}}|{{.Size}}")
        if not result["success"]:
            return [{"note": "Docker unavailable or not running"}]
        images = []
        for line in result["stdout"].splitlines():
            parts = line.split("|")
            if len(parts) == 3:
                images.append({"name": parts[0], "id": parts[1], "size": parts[2]})
        return images

    async def _pull_docker_image(self, image: str) -> Dict:
        self.logger.info(f"Pulling Docker image: {image}")
        result = await self._run_cmd("docker", "pull", image, timeout=120)
        return {"image": image, "success": result["success"], "output": result["stdout"][:500]}

    async def _boot_container(self, image: str, name: str, opts: Dict) -> Dict:
        cmd = ["docker", "run", "-d", "--name", name]
        for port in opts.get("ports", []):
            cmd += ["-p", port]
        for vol in opts.get("volumes", []):
            cmd += ["-v", vol]
        for env_var in opts.get("env", []):
            cmd += ["-e", env_var]
        cmd.append(image)
        result = await self._run_cmd(*cmd, timeout=60)
        return {
            "image": image,
            "container_name": name,
            "success": result["success"],
            "container_id": result["stdout"][:12] if result["success"] else None,
            "error": result["stderr"] if not result["success"] else None,
        }

    async def _run_docker_command(self, cmd: str) -> Dict:
        parts = ["docker"] + cmd.split()
        return await self._run_cmd(*parts, timeout=60)

    async def _run_pytest(self, suite: str) -> Dict:
        result = await self._run_cmd("python", "-m", "pytest", suite, "-v", "--tb=short", timeout=120)
        lines = result["stdout"].splitlines()
        summary = next((l for l in reversed(lines) if l.startswith("=")), "")
        return {
            "suite": suite,
            "success": result["success"],
            "summary": summary,
            "output": result["stdout"][-2000:],
        }
