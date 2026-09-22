import pytest
from mcp import Client

from openaq_mcp.server import create_server


@pytest.mark.anyio
async def test_server_exposes_only_three_guarded_tools() -> None:
    async with Client(create_server()) as client:
        tools = await client.list_tools()

    assert [tool.name for tool in tools.tools] == [
        "find_locations",
        "get_latest",
        "get_measurements",
    ]
    assert all(tool.annotations and tool.annotations.read_only_hint for tool in tools.tools)
