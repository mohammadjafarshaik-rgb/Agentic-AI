"""
Multi-Agent System — Main Entry Point
Wires all agents together, starts the event loop, and runs an interactive demo.
"""

import asyncio
import logging
import sys
from pathlib import Path

# Make sure local packages are importable
sys.path.insert(0, str(Path(__file__).parent))

from core.base import MessageBus
from agents.orchestration_agent import OrchestrationAgent
from agents.webex_agent import WebexAgent
from agents.database_agent import DatabaseAgent
from agents.github_agent import GitHubAgent
from agents.jenkins_agent import JenkinsAgent
from agents.test_agent import TestAgent
from agents.connectivity_agent import ConnectivityAgent

logger = logging.getLogger("main")


async def bootstrap(config: dict = None) -> dict:
    """Create and wire all agents. Returns a dict of named agents + the bus."""
    cfg = config or {}
    bus = MessageBus()

    agents = {
        "orchestration": OrchestrationAgent(bus),
        "webex":         WebexAgent(bus,
                                    bot_token=cfg.get("WEBEX_BOT_TOKEN", ""),
                                    webhook_secret=cfg.get("WEBEX_WEBHOOK_SECRET", "")),
        "database":      DatabaseAgent(bus),
        "github":        GitHubAgent(bus, repo_root=cfg.get("REPO_ROOT", ".")),
        "jenkins":       JenkinsAgent(bus,
                                       jenkins_url=cfg.get("JENKINS_URL", "http://localhost:8080"),
                                       username=cfg.get("JENKINS_USER", ""),
                                       api_token=cfg.get("JENKINS_TOKEN", "")),
        "test":          TestAgent(bus),
        "connectivity":  ConnectivityAgent(bus, check_interval=float(cfg.get("MONITOR_INTERVAL", 30))),
    }

    # Register a couple of demo endpoints for the connectivity agent
    conn: ConnectivityAgent = agents["connectivity"]
    demo_endpoints = cfg.get("MONITOR_ENDPOINTS", {
        "example": "https://example.com",
    })
    for name, url in demo_endpoints.items():
        conn._monitored[name] = {
            "url": url, "last_status": None, "last_check": None,
            "failures": 0, "registered_at": "boot",
        }

    logger.info("All agents bootstrapped ✅")
    return {"bus": bus, **agents}


async def run_demo(system: dict):
    """Run all agents concurrently and simulate some user interactions."""
    agents = system

    # Launch all agent loops concurrently
    tasks = [
        asyncio.create_task(agents["orchestration"].run(), name="orchestration"),
        asyncio.create_task(agents["webex"].run(),         name="webex"),
        asyncio.create_task(agents["database"].run(),      name="database"),
        asyncio.create_task(agents["github"].run(),        name="github"),
        asyncio.create_task(agents["jenkins"].run(),       name="jenkins"),
        asyncio.create_task(agents["test"].run(),          name="test"),
        asyncio.create_task(agents["connectivity"].run(),  name="connectivity"),
    ]

    webex: WebexAgent = agents["webex"]

    # Give agents a moment to spin up
    await asyncio.sleep(0.2)

    demo_queries = [
        ("user@example.com", "room-1", "Can you check the health of our services?"),
        ("user@example.com", "room-1", "There seems to be an error in the latest deployment."),
        ("user@example.com", "room-1", "Can you do a code review on the latest changes?"),
        ("user@example.com", "room-1", "I need help, nothing is working!"),
        ("user@example.com", "room-1", "I think we need a specialist for this issue."),
    ]

    for customer_id, room_id, message in demo_queries:
        print(f"\n{'='*60}")
        print(f"👤 Customer: {message}")
        reply = await webex.handle_customer_message(customer_id, room_id, message)
        print(f"🤖 Bot Reply: {reply}")
        await asyncio.sleep(0.5)

    print(f"\n{'='*60}")
    print("Demo complete. Cancelling agent tasks...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def interactive_mode(system: dict):
    """Run an interactive REPL for manual testing."""
    agents = system
    tasks = [
        asyncio.create_task(a.run(), name=n)
        for n, a in agents.items() if n != "bus"
    ]
    webex: WebexAgent = agents["webex"]

    await asyncio.sleep(0.2)
    print("\n🤖 Multi-Agent System — Interactive Mode")
    print("Type your message and press Enter. Ctrl+C to quit.\n")

    loop = asyncio.get_event_loop()
    try:
        while True:
            msg = await loop.run_in_executor(None, input, "You: ")
            if not msg.strip():
                continue
            reply = await webex.handle_customer_message("interactive-user", "cli-room", msg.strip())
            print(f"\nBot: {reply}\n")
    except (KeyboardInterrupt, EOFError):
        print("\nShutting down...")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def main():
    import os

    # Load minimal config from env
    cfg = {
        "WEBEX_BOT_TOKEN":     os.getenv("WEBEX_BOT_TOKEN", ""),
        "WEBEX_WEBHOOK_SECRET":os.getenv("WEBEX_WEBHOOK_SECRET", ""),
        "JENKINS_URL":         os.getenv("JENKINS_URL", "http://localhost:8080"),
        "JENKINS_USER":        os.getenv("JENKINS_USER", ""),
        "JENKINS_TOKEN":       os.getenv("JENKINS_TOKEN", ""),
        "REPO_ROOT":           os.getenv("REPO_ROOT", "."),
        "MONITOR_INTERVAL":    os.getenv("MONITOR_INTERVAL", "30"),
        "MONITOR_ENDPOINTS": {
            "google": "https://www.google.com",
            "github": "https://api.github.com",
        },
    }

    system = await bootstrap(cfg)

    mode = sys.argv[1] if len(sys.argv) > 1 else "demo"
    if mode == "interactive":
        await interactive_mode(system)
    else:
        await run_demo(system)


if __name__ == "__main__":
    asyncio.run(main())
