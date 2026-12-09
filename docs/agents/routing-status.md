# Delegate routing status

Durable record of owner-relayed delegate CLI/model availability and budget
status. No tool exposes this automatically (weekly quotas, provider outages,
spending caps) — the owner relays it in conversation, and it otherwise dies
with that session. This file is what lets a different orchestrator seat, in a
fresh session with no shared history, know the current routing constraints
without re-asking or discovering them the hard way.

Append-only in spirit, like `docs/orchestrator-log.md`: when a status goes
stale or is superseded, add a new entry rather than editing the old one, so
the history of what was true when stays visible. Unlike the work log, this
file may be edited to trim entries that are long superseded and no longer
useful context, since this is a status board, not a provenance record.

Every entry states: the destination, what the owner said, when, and how to
apply it. Treat every entry here as a claim to re-verify (a quota resets, an
outage resolves), not as permanent authority — the same posture as the work
log.

## How to apply

Before routing a new dispatch to any metered/quota-based destination, check
this file's most recent entry for that destination. If none exists or the
stated reset time has passed, the status is unknown — proceed normally, but
consider a cheap sanity check (a trivial prompt) before committing a real
task to a destination that failed recently. When the owner relays a new
status in conversation, add an entry here before continuing, so it survives
past the current session.

## Current status


**2026-12-06 17:49 +07 (owner instruction):** "cleared routing-status.md. codex,
agy, glm and qwen code are available for use." `codex`, `agy`, `glm`, and
`qwen` (Qwen Code) are authorized and available destinations for new dispatches;
no active quota or outage restrictions are recorded for them.


**2026-12-09 02:04 +07 (owner instruction):** "codex resets tomorrow so use codex for all implementation going forward." Use `codex` (e.g., `gpt-6.2-sol` / `gpt-6.2-astra`) as the default implementation destination going forward (quota resets 2026-12-10); continue pairing with cross-family `glm` (`glm-5.4`) and `agy` (`claude-opus-5-5-high` / `gemini-4-carbon`) for independent review and Lead System Architect sign-off.
