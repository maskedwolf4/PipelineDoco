"""Commands for the healing agent and its tools."""

import typer

from pipelinedoco.entrypoints.cli.data import JsonOption, _show


def mcp_check(as_json: JsonOption = False) -> None:
    """List the agent's tools. Fails if one of them is not marked as read-only."""
    from pipelinedoco.mcp_server import server  # slow to import, and `doco run` must stay fast

    tools = server.list_tools()
    write_tools = [t.name for t in tools if not (t.annotations and t.annotations.read_only_hint)]
    _show({"tools": [t.name for t in tools], "write_tools": write_tools}, as_json)
    if write_tools:
        raise typer.Exit(1)


def register(app: typer.Typer) -> None:
    """Add this area's commands to the doco app."""
    app.command()(mcp_check)
