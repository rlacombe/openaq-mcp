from __future__ import annotations

import atexit
from typing import Any

import anyio

from .archive import ArchiveClient
from .cache import ResponseCache
from .openaq_adapter import OpenAQAdapter
from .service import OpenAQService, error_response

INSTRUCTIONS = (
    "Discover locations before requesting measurements. Every measurement request must include "
    "one location, one sensor, timezone-aware start and end timestamps, and an explicit raw, hour, "
    "or day resolution. Start small, reuse cached results, preserve attribution, and narrow "
    "rejected queries instead of repeating them. The server chooses the API or public archive "
    "the requested scientific resolution."
)

_service: OpenAQService | None = None


def get_service() -> OpenAQService:
    global _service
    if _service is None:
        _service = OpenAQService(OpenAQAdapter(ResponseCache()), ArchiveClient())
    return _service


def close_service() -> None:
    global _service
    if _service is not None:
        _service.close()
        _service = None


atexit.register(close_service)


async def _call(method: str, **arguments: Any) -> dict[str, Any]:
    try:
        function = getattr(get_service(), method)
        return await anyio.to_thread.run_sync(lambda: function(**arguments))
    except Exception as error:  # tool errors must remain structured for agent recovery
        return error_response(error)


def create_server() -> Any:
    # Imported here so policy and service tests do not need to initialize MCP.
    from mcp.server.mcpserver import MCPServer
    from mcp.types import ToolAnnotations

    server = MCPServer("openaq-mcp", instructions=INSTRUCTIONS)

    @server.tool(
        name="find_locations",
        description=(
            "Find OpenAQ monitoring locations and sensor IDs. Use this before requesting readings. "
            "Provide exactly one geography: a two-letter country code, a bounding box, or a point "
            "and radius. Results are capped at 100."
        ),
        annotations=ToolAnnotations(
            title="Find OpenAQ locations",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def find_locations(
        iso: str | None = None,
        bbox: list[float] | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
        radius_m: int | None = None,
        parameter_id: int | None = None,
        monitor: bool | None = None,
        limit: int = 25,
    ) -> dict[str, Any]:
        return await _call(
            "find_locations",
            iso=iso,
            bbox=bbox,
            latitude=latitude,
            longitude=longitude,
            radius_m=radius_m,
            parameter_id=parameter_id,
            monitor=monitor,
            limit=limit,
        )

    @server.tool(
        name="get_latest",
        description=(
            "Get the latest reported values for one OpenAQ location. This is a snapshot, not an "
            "ingestion cursor; do not poll it to reconstruct history."
        ),
        annotations=ToolAnnotations(
            title="Get latest OpenAQ readings",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def get_latest(location_id: int) -> dict[str, Any]:
        return await _call("get_latest", location_id=location_id)

    @server.tool(
        name="get_measurements",
        description=(
            "Get a bounded series for one location and sensor. Always provide timezone-aware start "
            "and end timestamps and choose raw, hour, or day explicitly. Results are capped at "
            "500 "
            "records; narrow rejected or truncated queries. Historical raw data may come from the "
            "OpenAQ public archive."
        ),
        annotations=ToolAnnotations(
            title="Get OpenAQ measurements",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def get_measurements(
        location_id: int,
        sensor_id: int,
        datetime_from: str,
        datetime_to: str,
        resolution: str,
        max_results: int = 500,
    ) -> dict[str, Any]:
        return await _call(
            "get_measurements",
            location_id=location_id,
            sensor_id=sensor_id,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
            max_results=max_results,
        )

    return server


def main() -> None:
    create_server().run(transport="stdio")


if __name__ == "__main__":
    main()
