# Package architecture

The package separates upstream access, policy, orchestration, and transport:

- `openaq_adapter.py` wraps the official SDK, serializes requests, and caches
  equivalent responses.
- `archive.py` lists and reads the public S3 archive without AWS credentials.
- `policy.py` validates intervals, resolutions, routing, and fixed ceilings.
- `jobs.py` persists multi-location plans and writes file-backed results.
- `service.py` implements the task-level operations and common response shape.
- `server.py` exposes those operations as MCP tools over stdio.
- `cache.py` provides the SQLite response cache.

The request path is:

```text
MCP tool or Python caller
        ↓
OpenAQService task and response envelope
        ↓
policy validation and query planning
        ↓
cached SDK adapter or bounded archive client
```

Keep policy decisions out of the transport layer. New tools should call the
service layer, return structured provenance and usage, and receive tests at the
policy, service, and MCP boundaries.

## Design invariants

- Every historical measurement request has explicit geography, time,
  parameter, and resolution.
- Inline data remain small; larger tables use persistent file-backed jobs.
- One plan shares API, archive-object, and byte budgets across all targets.
- Equivalent API requests pass through the SQLite cache.
- Historical raw data use the public archive when policy allows it.
- Tool responses report provenance, actual usage, warnings, and structured
  errors.
- The MCP layer exposes research tasks and never accepts arbitrary API paths.

Read [the agent guide](../../docs/agent-guide.md) before extending the public
tool surface.
