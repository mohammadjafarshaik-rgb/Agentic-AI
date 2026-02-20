# Multi-Agent AI System

A production-grade, fully async Python implementation of the 7-agent architecture shown in the design diagrams, plus an interactive dashboard UI.

## Architecture

```
User/Customer ←→ WebexAgent ←→ OrchestrationAgent ←→ SMEs
                                     ↕           ↕
                          ConnectivityAgent   TestAgent
                                     ↕           ↕
                         DatabaseAgent  GitHubAgent  JenkinsAgent
```

## Agents

| Agent | Role |
|---|---|
| **OrchestrationAgent** | Central brain. Classifies query intent, routes to sub-agents, coordinates multi-step workflows |
| **WebexAgent** | Customer-facing interface. Parses messages, sends Webex API replies, manages sessions |
| **DatabaseAgent** | Maintains customer profiles, logs, configs, and session history |
| **GitHubAgent** | Checks code, validates configs, retrieves commits and PRs |
| **JenkinsAgent** | Analyses build logs, triggers test/deploy jobs when needed |
| **TestAgent** | Docker ops, node health checks, file presence, pytest runner |
| **ConnectivityAgent** | 24/7 endpoint monitoring, telemetry collection, failure alerting |

## Quick Start

```bash
cd multi_agent_system

# Install dependencies
pip install -r requirements.txt

# Run the demo (simulates 5 customer queries)
python main.py

# Run interactive mode (type your own messages)
python main.py interactive
```

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `WEBEX_BOT_TOKEN` | *(empty)* | Webex bot access token |
| `WEBEX_WEBHOOK_SECRET` | *(empty)* | Webhook HMAC secret |
| `JENKINS_URL` | `http://localhost:8080` | Jenkins server URL |
| `JENKINS_USER` | *(empty)* | Jenkins username |
| `JENKINS_TOKEN` | *(empty)* | Jenkins API token |
| `REPO_ROOT` | `.` | Path to your git repository |
| `MONITOR_INTERVAL` | `30` | Connectivity check interval (seconds) |

Without tokens set, all external API calls fall back to realistic stub responses so the system runs fully offline.

## Dashboard

Open `dashboard.html` in a browser for the live monitoring UI featuring:
- Real-time agent status cards
- Live message bus feed
- Intent classification chart
- Connectivity endpoint monitor
- CI/CD pipeline table
- Interactive Webex chat simulator
- Active workflow timeline

## Intent Classification

The Orchestration Agent uses rule-based classification (swap `classify_intent()` in `agents/orchestration_agent.py` for an LLM call):

| Intent | Triggers |
|---|---|
| `health_check` | health, status, up, running, alive |
| `debug` | error, exception, crash, failing, broken |
| `code_review` | review, PR, lint, code quality |
| `check_infra` | infrastructure, docker, kubernetes, node |
| `deploy` | deploy, release, rollout, push to prod |
| `escalate_sme` | specialist, expert, beyond my scope |
| `customer_support` | help, question, problem |

## Extending

- **Add an agent**: subclass `BaseAgent`, register handlers, add to `bootstrap()` in `main.py`
- **Add an intent**: append a `(Intent, regex)` tuple to `INTENT_RULES` in `orchestration_agent.py`
- **Swap the classifier**: replace `classify_intent()` with an LLM API call (Claude, GPT-4, etc.)
- **Use a real message broker**: swap `MessageBus` with an AMQP/Redis adapter behind the same interface
