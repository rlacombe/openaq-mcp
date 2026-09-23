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

Keep policy decisions out of the transport layer. New tools should call the
service layer, return structured provenance and usage, and receive tests at the
policy, service, and MCP boundaries.
