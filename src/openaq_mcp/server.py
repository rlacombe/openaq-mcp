"""Local stdio MCP transport for the guarded OpenAQ service."""

from __future__ import annotations

import atexit
from typing import Any

import anyio

from . import __version__
from .archive import ArchiveClient
from .cache import ResponseCache
from .openaq_adapter import OpenAQAdapter
from .service import OpenAQService, error_response

INSTRUCTIONS = (
    "Resolve parameters and discover locations before requesting measurements. Inspect sensor "
    "coverage, then choose the coarsest resolution that answers the question. Use get_measurements "
    "for one small sensor series. Use plan_query for several locations, several sensors, complete "
    "exports, or results likely to exceed 500 rows; inspect its estimate before calling run_query "
    "once (pass background=True for large multi-year archive jobs and poll inspect_result, or "
    "cancel_query to stop while keeping completed checkpoints). Revisit saved work with "
    "inspect_result. Do not poll get_latest for history or repeat a rejected call unchanged. "
    "Read warnings, truncation, provenance, and usage in every response. Preserve units and "
    "attribution. The server selects the API or public archive while preserving the requested "
    "scientific resolution."
)

_service: OpenAQService | None = None


def get_service() -> OpenAQService:
    """Return the process-wide service, creating it lazily."""
    global _service
    if _service is None:
        cache = ResponseCache()
        _service = OpenAQService(OpenAQAdapter(cache), ArchiveClient(cache=cache))
    return _service


def close_service() -> None:
    """Close and clear the process-wide service."""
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
    """Create the MCP server and register its guarded task-level tools."""
    # Imported here so policy and service tests do not need to initialize MCP.
    from mcp.server.mcpserver import MCPServer
    from mcp.types import ToolAnnotations

    server = MCPServer("openaq-mcp", version=__version__, instructions=INSTRUCTIONS)

    @server.tool(
        name="plan_query",
        description=(
            "Plan a bounded file-backed query for up to 100 OpenAQ locations and all matching "
            "sensors for one parameter. The plan resolves sensors, routes API and archive work, "
            "and reports estimated requests and archive objects without downloading measurements."
        ),
        annotations=ToolAnnotations(
            title="Plan a multi-location OpenAQ query",
            readOnlyHint=False,
            destructiveHint=False,
            idempotentHint=False,
            openWorldHint=True,
        ),
    )
    async def plan_query(
        location_ids: list[int],
        parameter_id: int,
        datetime_from: str,
        datetime_to: str,
        resolution: str,
    ) -> dict[str, Any]:
        """Plan bounded work across locations and matching sensors."""
        return await _call(
            "plan_query",
            location_ids=location_ids,
            parameter_id=parameter_id,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
        )

    @server.tool(
        name="run_query",
        description=(
            "Execute or resume a previously inspected query plan. Large results are written as CSV "
            "in the server-managed result directory. Execution shares fixed API, archive-object, "
            "and byte budgets across the whole job, checkpoints archive chunks for resume, and "
            "supports background=True for long archive downloads (poll status with inspect_result)."
        ),
        annotations=ToolAnnotations(
            title="Run a planned OpenAQ query",
            readOnlyHint=False,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def run_query(plan_id: str, background: bool = False) -> dict[str, Any]:
        """Execute or resume a saved query plan and return its local result metadata."""
        return await _call("run_query", plan_id=plan_id, background=background)

    @server.tool(
        name="cancel_query",
        description=(
            "Cancel a planned or running background query plan. Completed archive chunk "
            "checkpoints are preserved so run_query can resume without repeating S3 downloads."
        ),
        annotations=ToolAnnotations(
            title="Cancel an OpenAQ query",
            readOnlyHint=False,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=False,
        ),
    )
    async def cancel_query(plan_id: str) -> dict[str, Any]:
        """Request cancellation of a planned or background query."""
        return await _call("cancel_query", plan_id=plan_id)

    @server.tool(
        name="inspect_result",
        description=(
            "Inspect a saved query plan or completed result by ID. Returns its status, query, "
            "targets, budgets, provenance, usage, summary statistics, and local output path "
            "without rerunning it. Pass sample_limit (1 to 200) to preview completed CSV rows."
        ),
        annotations=ToolAnnotations(
            title="Inspect an OpenAQ query result",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=False,
        ),
    )
    async def inspect_result(result_id: str, sample_limit: int = 0) -> dict[str, Any]:
        """Inspect saved plan or result metadata without upstream work."""
        return await _call("inspect_result", result_id=result_id, sample_limit=sample_limit)

    @server.tool(
        name="find_locations",
        description=(
            "Find OpenAQ monitoring locations and sensor IDs. Use this before requesting readings. "
            "Provide exactly one geography: a two-letter country code, a bounding box, or a point "
            "and radius up to 25,000 meters (25 km). Results are capped at 100."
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
        """Discover locations through one bounded geographic selector."""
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
        """Return the latest values for a known location."""
        return await _call("get_latest", location_id=location_id)

    @server.tool(
        name="inspect_sensor",
        description=(
            "Inspect one sensor's parameter, reporting period, time coverage, completeness, "
            "summary "
            "statistics, and location provenance before downloading measurements."
        ),
        annotations=ToolAnnotations(
            title="Inspect OpenAQ sensor coverage",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def inspect_sensor(location_id: int, sensor_id: int) -> dict[str, Any]:
        """Inspect coverage and metadata for a location sensor."""
        return await _call("inspect_sensor", location_id=location_id, sensor_id=sensor_id)

    @server.tool(
        name="get_measurements",
        description=(
            "Get a bounded series for one location and sensor. Always provide timezone-aware start "
            "and end timestamps and choose raw, hour, day, month, or year explicitly. Results are "
            "capped at "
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
        """Retrieve one bounded sensor series at an explicit resolution."""
        return await _call(
            "get_measurements",
            location_id=location_id,
            sensor_id=sensor_id,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            resolution=resolution,
            max_results=max_results,
        )

    @server.tool(
        name="summarize_measurements",
        description=(
            "Compute a bounded OpenAQ server-side profile for one sensor, grouped by hour of day, "
            "day of week, or month of year. Use inspect_sensor first and keep the interval within "
            "366 days."
        ),
        annotations=ToolAnnotations(
            title="Summarize OpenAQ measurements",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def summarize_measurements(
        location_id: int,
        sensor_id: int,
        datetime_from: str,
        datetime_to: str,
        group_by: str,
    ) -> dict[str, Any]:
        """Return one bounded OpenAQ server-side temporal profile."""
        return await _call(
            "summarize_measurements",
            location_id=location_id,
            sensor_id=sensor_id,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            group_by=group_by,
        )

    @server.tool(
        name="resolve_parameter",
        description=(
            "Resolve a pollutant or meteorological name such as PM2.5 or nitrogen dioxide to "
            "OpenAQ parameter IDs and units. Use this before filtered discovery."
        ),
        annotations=ToolAnnotations(
            title="Resolve OpenAQ parameter",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def resolve_parameter(
        query: str,
        parameter_type: str | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Resolve a human parameter name to OpenAQ catalog entries."""
        return await _call(
            "resolve_parameter",
            query=query,
            parameter_type=parameter_type,
            limit=limit,
        )

    @server.tool(
        name="compare_locations",
        description=(
            "Compare 2 to 5 known monitoring locations for one parameter using monitor type, "
            "provider, instrument, license, sensor coverage, and summary metadata."
        ),
        annotations=ToolAnnotations(
            title="Compare OpenAQ locations",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def compare_locations(
        location_ids: list[int],
        parameter_id: int,
        minimum_coverage: float | None = None,
    ) -> dict[str, Any]:
        """Compare bounded metadata and coverage across known locations."""
        return await _call(
            "compare_locations",
            location_ids=location_ids,
            parameter_id=parameter_id,
            minimum_coverage=minimum_coverage,
        )

    @server.tool(
        name="summarize_available_data",
        description=(
            "Summarize where a parameter is available. Without iso, return matching countries. "
            "With a two-letter iso code, return bounded location, provider, and instrument "
            "coverage."
        ),
        annotations=ToolAnnotations(
            title="Summarize OpenAQ data availability",
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=True,
        ),
    )
    async def summarize_available_data(
        parameter_id: int,
        iso: str | None = None,
        monitor: bool | None = None,
    ) -> dict[str, Any]:
        """Summarize bounded geographic availability for one parameter."""
        return await _call(
            "summarize_available_data",
            parameter_id=parameter_id,
            iso=iso,
            monitor=monitor,
        )

    return server


def main() -> None:
    """Run the OpenAQ MCP server over standard input and output."""
    create_server().run(transport="stdio")


if __name__ == "__main__":
    main()
