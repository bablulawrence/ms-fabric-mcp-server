# ABOUTME: CLI entry point for the ms-fabric-mcp-server package.
# ABOUTME: Provides argument parsing and runs the MCP server.
"""CLI entry point for ms-fabric-mcp-server.

This module provides the command-line interface for running the Fabric MCP server.
"""

import argparse
import logging
import sys

from . import __version__
from .server import create_fabric_server

logger = logging.getLogger(__name__)


PROFILES: dict[str, frozenset[str]] = {
    "discovery": frozenset(
        {
            "list_workspaces",
            "list_items",
            "get_item",
            "list_folders",
            "resolve_item",
            "inspect_onelake",
            "search_catalog",
            "list_shortcuts",
            "list_connections",
            "list_item_jobs",
        }
    ),
    "authoring": frozenset(
        {
            "list_workspaces",
            "list_items",
            "get_item",
            "list_folders",
            "resolve_item",
            "inspect_onelake",
            "search_catalog",
            "list_shortcuts",
            "list_connections",
            "manage_connection",
            "list_item_jobs",
            "get_job_status",
            "get_operation_result",
            "run_on_demand_job",
            "create_pipeline",
            "get_pipeline_definition",
            "edit_pipeline",
            "get_pipeline_activity_runs",
            "create_notebook",
            "get_notebook_cells",
            "edit_notebook_cells",
            "diagnose_notebook_run",
            "get_semantic_model_definition",
            "edit_semantic_model",
            "refresh_semantic_model",
            "execute_dax_query",
            "get_report_definition",
            "add_report_pages",
            "get_sql_endpoint",
            "execute_sql_query",
        }
    ),
}


def apply_profile(server, profile: str) -> None:
    """Restrict visible MCP tools to a named profile using FastMCP 3 allowlisting."""
    if profile == "all":
        return
    if profile not in PROFILES:
        raise ValueError(f"Unknown profile: {profile}")
    if not hasattr(server, "enable"):
        raise RuntimeError(
            f"The {profile} profile needs FastMCP 3 with allowlist support."
        )
    server.enable(names=set(PROFILES[profile]), only=True)


def parse_args(args=None):
    """Parse command-line arguments.

    Args:
        args: Optional list of arguments (defaults to sys.argv)

    Returns:
        Parsed arguments namespace
    """
    parser = argparse.ArgumentParser(
        prog="ms-fabric-mcp-server",
        description="MCP server for Microsoft Fabric - exposes Fabric operations as MCP tools",
    )

    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {__version__}"
    )

    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default=None,
        help="Override MCP_LOG_LEVEL environment variable",
    )

    parser.add_argument(
        "--profile",
        choices=["all", "discovery", "authoring"],
        default="all",
        help="Expose all tools, read-only discovery tools, or the focused authoring set (FastMCP 3)",
    )
    return parser.parse_args(args)


def main(args=None):
    """Main entry point for the CLI.

    Args:
        args: Optional list of arguments (defaults to sys.argv)
    """
    parsed_args = parse_args(args)

    try:
        # Create and run the server
        server = create_fabric_server(log_level=parsed_args.log_level)
        apply_profile(server, parsed_args.profile)
        server.run()

    except KeyboardInterrupt:
        logger.info("Server stopped by user")
        sys.exit(0)

    except Exception as exc:
        logger.error(f"Server error: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
