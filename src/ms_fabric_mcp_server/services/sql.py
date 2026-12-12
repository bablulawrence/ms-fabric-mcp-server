# ABOUTME: Service for Fabric SQL operations.
# ABOUTME: Handles SQL endpoint discovery and query execution.
"""Fabric SQL Warehouse Service for connecting and executing queries."""

import json
import logging
import os
import random
import struct
import time
from itertools import chain, repeat
from typing import Any, Dict, List, Optional

try:
    import pyodbc
    from azure.identity import DefaultAzureCredential

    PYODBC_AVAILABLE = True
except ImportError:
    PYODBC_AVAILABLE = False
    DefaultAzureCredential = None
    pyodbc = None

from ..client.exceptions import (FabricConnectionError, FabricError,
                                 FabricItemNotFoundError)
from ..client.http_client import FabricClient
from ..models.results import QueryResult

# OpenTelemetry auto-instrumentation for database operations
try:
    from opentelemetry import trace
    from opentelemetry.instrumentation.dbapi import trace_integration

    OTEL_AVAILABLE = True
except ImportError:
    OTEL_AVAILABLE = False

logger = logging.getLogger(__name__)

ODBC_DRIVER_PREFERENCE = (
    "ODBC Driver 18 for SQL Server",
    "ODBC Driver 17 for SQL Server",
)


def _resolve_odbc_driver() -> str:
    """Pick an installed SQL Server ODBC driver.

    Honours the ``FABRIC_ODBC_DRIVER`` environment variable as an explicit
    override. Otherwise prefers Driver 18, falling back to Driver 17. Both
    drivers are wire-compatible with the connection strings used by this
    service because ``Encrypt`` and ``TrustServerCertificate`` are set
    explicitly (Driver 18 only differs from 17 in the *default* for those
    settings).

    Raises:
        FabricConnectionError: when no compatible driver is installed, or
            when ``FABRIC_ODBC_DRIVER`` is set to a driver that is not
            present.
    """
    if not PYODBC_AVAILABLE:
        raise FabricConnectionError(
            "pyodbc is not installed. Install with `pip install ms-fabric-mcp-server[sql]`."
        )
    available = pyodbc.drivers()
    override = os.environ.get("FABRIC_ODBC_DRIVER")
    if override:
        if override in available:
            return override
        raise FabricConnectionError(
            f"FABRIC_ODBC_DRIVER='{override}' is not installed. "
            f"Detected drivers: {available}"
        )
    for preferred in ODBC_DRIVER_PREFERENCE:
        if preferred in available:
            return preferred
    raise FabricConnectionError(
        "No compatible SQL Server ODBC driver found. Install "
        f"{ODBC_DRIVER_PREFERENCE[0]!r} (preferred) or "
        f"{ODBC_DRIVER_PREFERENCE[1]!r}. "
        f"Detected drivers: {available}"
    )


class FabricSQLService:
    """Service for connecting to Fabric SQL Warehouse through SQL endpoint.

    This service provides SQL query execution capabilities for Fabric warehouses
    using pyodbc with Azure authentication and optional OpenTelemetry tracing.

    Note:
        This service requires optional dependencies. Install with:
        ```bash
        pip install ms-fabric-mcp-server[sql]
        ```

    Example:
        ```python
        from ms_fabric_mcp_server import FabricConfig, FabricClient
        from ms_fabric_mcp_server.services import (
            FabricWorkspaceService,
            FabricItemService,
            FabricSQLService
        )

        config = FabricConfig.from_environment()
        client = FabricClient(config)
        workspace_service = FabricWorkspaceService(client)
        item_service = FabricItemService(client, workspace_service)
        sql_service = FabricSQLService(client, workspace_service, item_service)

        # Get warehouse SQL endpoint
        endpoint = sql_service.get_warehouse_sql_endpoint(
            workspace_name="MyWorkspace",
            warehouse_name="MyWarehouse"
        )

        # Connect and query
        with sql_service:
            sql_service.connect(endpoint)
            result = sql_service.execute_query("SELECT TOP 10 * FROM sales")

            for row in result.data:
                print(row)
        ```
    """

    def __init__(
        self,
        client: FabricClient,
        workspace_service: "FabricWorkspaceService",
        item_service: "FabricItemService",
    ):
        """Initialize the SQL service.

        Args:
            client: FabricClient instance for API requests
            workspace_service: FabricWorkspaceService for workspace operations
            item_service: FabricItemService for item operations

        Raises:
            ImportError: If pyodbc is not installed
        """
        if not PYODBC_AVAILABLE:
            raise ImportError(
                "pyodbc is required for SQL operations. "
                "Install with: pip install ms-fabric-mcp-server[sql]"
            )

        self.client = client
        self.workspace_service = workspace_service
        self.item_service = item_service
        self._connection = None
        self._sql_endpoint = None
        self._database = None

        # Enable OpenTelemetry auto-instrumentation if available
        if OTEL_AVAILABLE:
            try:
                # This creates CLIENT spans that appear in Dependencies table
                trace_integration(pyodbc, "connect", "sqlserver")
                logger.debug("OpenTelemetry auto-instrumentation enabled for SQL")
            except Exception as exc:
                logger.warning(f"Failed to enable OpenTelemetry for SQL: {exc}")

        logger.debug("FabricSQLService initialized")

    def get_sql_endpoint(
        self, workspace_name: str, item_name: str, item_type: str = "Warehouse"
    ) -> str:
        """Get the SQL endpoint for a Fabric Warehouse or Lakehouse.

        This unified method supports both Warehouse and Lakehouse SQL endpoints,
        enabling direct T-SQL queries against either item type using the same
        connection pattern.

        Args:
            workspace_name: Name of the workspace
            item_name: Name of the Warehouse or Lakehouse
            item_type: Type of the item - "Warehouse" (default) or "Lakehouse"

        Returns:
            SQL endpoint URL (e.g., "abc-123.datawarehouse.fabric.microsoft.com")

        Raises:
            FabricItemNotFoundError: If item not found
            FabricError: If endpoint retrieval fails
            ValueError: If item_type is not supported

        Example:
            ```python
            # Get Warehouse SQL endpoint
            endpoint = sql_service.get_sql_endpoint(
                workspace_name="Analytics",
                item_name="MainWarehouse",
                item_type="Warehouse"
            )

            # Get Lakehouse SQL endpoint
            endpoint = sql_service.get_sql_endpoint(
                workspace_name="Analytics",
                item_name="DataLakehouse",
                item_type="Lakehouse"
            )

            print(f"Endpoint: {endpoint}")
            ```
        """
        logger.info(
            f"Getting SQL endpoint for {item_type} '{item_name}' "
            f"in workspace '{workspace_name}'"
        )

        # Validate item_type
        if item_type not in ["Warehouse", "Lakehouse"]:
            raise ValueError(
                f"Unsupported item_type '{item_type}'. "
                "Supported types: Warehouse, Lakehouse"
            )

        try:
            # Resolve workspace ID
            workspace_id = self.workspace_service.resolve_workspace_id(workspace_name)

            # Get item
            item = self.item_service.get_item_by_name(
                workspace_id, item_name, item_type
            )

            # Build API endpoint based on item type
            if item_type == "Warehouse":
                endpoint = f"workspaces/{workspace_id}/warehouses/{item.id}"
            else:  # Lakehouse
                endpoint = f"workspaces/{workspace_id}/lakehouses/{item.id}"

            # Get item properties to retrieve SQL endpoint
            response = self.client.make_api_request("GET", endpoint)
            item_details = response.json()

            # Extract connection string based on item type
            if item_type == "Warehouse":
                connection_string = item_details.get("properties", {}).get(
                    "connectionString", ""
                )
            else:  # Lakehouse
                connection_string = (
                    item_details.get("properties", {})
                    .get("sqlEndpointProperties", {})
                    .get("connectionString", "")
                )

            if not connection_string:
                raise FabricError(
                    f"No SQL endpoint found for {item_type} '{item_name}'"
                )

            logger.info(f"SQL endpoint retrieved: {connection_string}")
            return connection_string

        except FabricItemNotFoundError:
            raise
        except ValueError:
            raise
        except Exception as exc:
            logger.error(f"Failed to get SQL endpoint: {exc}")
            raise FabricError(f"Failed to get SQL endpoint: {exc}")

    def get_warehouse_sql_endpoint(
        self, workspace_name: str, warehouse_name: str
    ) -> str:
        """Get the SQL endpoint for a Fabric warehouse.

        This is a convenience method that calls get_sql_endpoint with item_type="Warehouse".
        For new code, prefer using get_sql_endpoint directly.

        Args:
            workspace_name: Name of the workspace
            warehouse_name: Name of the warehouse

        Returns:
            SQL endpoint URL (e.g., "abc-123.datawarehouse.fabric.microsoft.com")

        Raises:
            FabricItemNotFoundError: If warehouse not found
            FabricError: If endpoint retrieval fails

        Example:
            ```python
            endpoint = sql_service.get_warehouse_sql_endpoint(
                workspace_name="Analytics",
                warehouse_name="MainWarehouse"
            )
            ```
        """
        return self.get_sql_endpoint(workspace_name, warehouse_name, "Warehouse")

    def _get_token_bytes(self) -> bytes:
        """Get Azure authentication token formatted for ODBC.

        Returns:
            Token bytes formatted for SQL Server ODBC driver

        Raises:
            FabricConnectionError: If authentication fails
        """
        try:
            credential = DefaultAzureCredential()
            token = credential.get_token("https://database.windows.net/.default")

            # ODBC token must be a Windows-style byte string, padded with zero bytes
            token_bytes = bytes(token.token, "UTF-8")
            token_bytes = bytes(chain.from_iterable(zip(token_bytes, repeat(0))))
            token_bytes = (
                struct.pack("<i", len(token_bytes)) + token_bytes
            )  # length prefix

            return token_bytes

        except Exception as exc:
            logger.error(f"Failed to get authentication token: {exc}")
            raise FabricConnectionError(f"Authentication failed: {exc}")

    def _create_connection(self, sql_endpoint: str, database: str = "Metadata"):
        """Create a new independent pyodbc connection.

        Returns a fresh connection object without mutating ``self._connection``.
        This is safe for concurrent use because each caller receives its own
        connection.

        Args:
            sql_endpoint: The SQL endpoint URL.
            database: Database name to connect to.

        Returns:
            A ``pyodbc.Connection`` instance.

        Raises:
            FabricConnectionError: If connection fails.
        """
        try:
            token_bytes = self._get_token_bytes()
            attrs = {1256: token_bytes}  # SQL_COPT_SS_ACCESS_TOKEN

            if "," not in sql_endpoint and ":" not in sql_endpoint:
                sql_endpoint = f"{sql_endpoint},1433"

            driver = _resolve_odbc_driver()
            cnx_str = (
                f"Driver={{{driver}}};"
                f"Server={sql_endpoint};"
                f"Database={database};"
                "Encrypt=yes;TrustServerCertificate=no"
            )

            logger.info(
                f"Creating connection to SQL endpoint: {sql_endpoint}, "
                f"database: {database}, driver: {driver!r}"
            )
            connection = pyodbc.connect(cnx_str, attrs_before=attrs, autocommit=True)
            return connection

        except Exception as exc:
            logger.error(f"Failed to connect to SQL endpoint {sql_endpoint}: {exc}")
            raise FabricConnectionError(f"Connection failed: {exc}")

    def connect(self, sql_endpoint: str, database: str = "Metadata") -> None:
        """Connect to Fabric SQL Warehouse.

        Args:
            sql_endpoint: The SQL endpoint URL
                (e.g., "abc-123.datawarehouse.fabric.microsoft.com")
            database: Database name to connect to (default: "Metadata")

        Raises:
            FabricConnectionError: If connection fails

        Example:
            ```python
            sql_service.connect(
                sql_endpoint="abc-123.datawarehouse.fabric.microsoft.com",
                database="sales_dw"
            )
            ```
        """
        try:
            # Close existing connection if any
            self.close()

            self._connection = self._create_connection(sql_endpoint, database)
            self._sql_endpoint = sql_endpoint
            self._database = database
            logger.info("Successfully connected to Fabric SQL Warehouse")

        except Exception as exc:
            logger.error(f"Failed to connect to SQL endpoint {sql_endpoint}: {exc}")
            raise FabricConnectionError(f"Connection failed: {exc}")

    def _execute_query_with_connection(
        self,
        connection,
        query: str,
        sql_endpoint: str = None,
        database: str = None,
        max_rows: Optional[int] = None,
    ) -> QueryResult:
        """Execute a query using the given connection.

        This is the inner implementation shared by :meth:`execute_query` (stateful)
        and :meth:`execute_sql_query` (per-call connection).  On a transient ODBC
        error the method retries once with a fresh connection when *sql_endpoint*
        and *database* are provided.
        """
        for attempt in range(2):
            try:
                logger.info(f"Executing query: {query[:100]}...")
                cursor = connection.cursor()
                cursor.execute(query)

                columns = (
                    [column[0] for column in cursor.description]
                    if cursor.description
                    else []
                )
                rows = (
                    cursor.fetchall()
                    if max_rows is None
                    else cursor.fetchmany(max_rows + 1)
                )
                data = []
                truncated = False
                size = 0
                for row in rows:
                    row_dict = {}
                    for i, column in enumerate(columns):
                        row_dict[column] = row[i]
                    if max_rows is not None:
                        size += len(json.dumps(row_dict, default=str).encode())
                        if len(data) >= max_rows or size > 256 * 1024:
                            truncated = True
                            break
                    data.append(row_dict)

                result = QueryResult(
                    status="success",
                    data=data,
                    columns=columns,
                    row_count=len(data),
                    truncated=truncated,
                    message=f"Query executed successfully. Returned {len(data)} rows.",
                )

                logger.info(f"Query executed successfully. Returned {len(data)} rows.")
                return result

            except Exception as exc:
                if attempt == 0 and self._is_transient_odbc_error(exc):
                    delay = random.uniform(5, 10)
                    logger.warning(
                        f"Transient SQL error detected; retrying in {delay:.1f}s: {exc}"
                    )
                    time.sleep(delay)
                    if sql_endpoint and database:
                        try:
                            connection = self._create_connection(sql_endpoint, database)
                        except Exception as reconnect_exc:
                            logger.warning(f"Retry reconnect failed: {reconnect_exc}")
                    continue

                logger.error(f"Query execution failed: {exc}")
                return QueryResult(
                    status="error",
                    data=[],
                    columns=[],
                    row_count=0,
                    message=f"Query execution failed: {exc}",
                )

    def _execute_statement_with_connection(
        self,
        connection,
        statement: str,
        allow_ddl: bool = False,
    ) -> Dict[str, Any]:
        """Execute a DML/DDL statement using the given connection.

        This is the inner implementation shared by :meth:`execute_statement`
        (stateful) and :meth:`execute_sql_statement` (per-call connection).
        """
        if not self._is_dml_statement(statement):
            if allow_ddl and self._is_ddl_statement(statement):
                pass
            elif self._is_ddl_statement(statement):
                message = (
                    "DDL statements require allow_ddl=True. "
                    "Set allow_ddl=True to execute CREATE, ALTER, DROP, or TRUNCATE statements."
                )
                logger.warning(message)
                return {"status": "error", "affected_rows": 0, "message": message}
            else:
                message = (
                    "Use execute_sql_query for SELECT, SHOW, or DESCRIBE statements. "
                    "This tool only supports DML (INSERT, UPDATE, DELETE, MERGE) "
                    "and DDL (with allow_ddl=True)."
                )
                logger.warning(message)
                return {"status": "error", "affected_rows": 0, "message": message}

        try:
            logger.info(f"Executing statement: {statement[:100]}...")
            cursor = connection.cursor()
            cursor.execute(statement)
            affected_rows = cursor.rowcount

            result = {
                "status": "success",
                "affected_rows": affected_rows,
                "message": f"Statement executed successfully. {affected_rows} rows affected.",
            }

            logger.info(
                f"Statement executed successfully. {affected_rows} rows affected."
            )
            return result

        except Exception as exc:
            logger.error(f"Statement execution failed: {exc}")
            return {
                "status": "error",
                "affected_rows": 0,
                "message": f"Statement execution failed: {exc}",
            }

    def execute_query(self, query: str) -> QueryResult:
        """Execute a SQL query and return results.

        Args:
            query: SQL query to execute (SELECT, SHOW, DESCRIBE, etc.)

        Returns:
            QueryResult containing the query results

        Raises:
            FabricConnectionError: If not connected

        Example:
            ```python
            result = sql_service.execute_query(
                "SELECT TOP 100 * FROM sales ORDER BY date DESC"
            )

            if result.status == "success":
                print(f"Returned {result.row_count} rows")
                for row in result.data:
                    print(row)
            ```
        """
        if not self._connection:
            raise FabricConnectionError(
                "Not connected to SQL endpoint. Call connect() first."
            )

        return self._execute_query_with_connection(
            self._connection, query, self._sql_endpoint, self._database
        )

    def execute_statement(
        self, statement: str, allow_ddl: bool = False
    ) -> Dict[str, Any]:
        """Execute a DML SQL statement (INSERT, UPDATE, DELETE, MERGE).

        Args:
            statement: DML SQL statement to execute
            allow_ddl: If True, allow DDL statements (CREATE/ALTER/DROP/TRUNCATE)

        Returns:
            Dictionary with execution status and affected rows

        Raises:
            FabricConnectionError: If not connected

        Note:
            DDL statements are supported only on Warehouse SQL endpoints. Lakehouse
            SQL endpoints are read-only and will reject DDL at the API level.

        Example:
            ```python
            result = sql_service.execute_statement(
                "UPDATE sales SET status = 'processed' WHERE date = '2025-01-01'"
            )

            if result["status"] == "success":
                print(f"Affected {result['affected_rows']} rows")
            ```
        """
        if not self._connection:
            raise FabricConnectionError(
                "Not connected to SQL endpoint. Call connect() first."
            )

        return self._execute_statement_with_connection(
            self._connection, statement, allow_ddl=allow_ddl
        )

    @staticmethod
    def _is_dml_statement(statement: str) -> bool:
        """Return True if the statement starts with a DML keyword."""
        if not statement:
            return False
        first_token = statement.lstrip().split(None, 1)
        if not first_token:
            return False
        return first_token[0].upper() in {"INSERT", "UPDATE", "DELETE", "MERGE"}

    @staticmethod
    def _is_ddl_statement(statement: str) -> bool:
        """Return True if the statement starts with a DDL keyword."""
        if not statement:
            return False
        first_token = statement.lstrip().split(None, 1)
        if not first_token:
            return False
        return first_token[0].upper() in {"CREATE", "ALTER", "DROP", "TRUNCATE"}

    @staticmethod
    def _is_transient_odbc_error(exc: Exception) -> bool:
        message = str(exc).lower()
        transient_codes = ("hyt00", "hyt01", "08s01")
        if "cursor closed" in message:
            return True
        if any(code in message for code in transient_codes):
            return True
        for arg in getattr(exc, "args", ()) or ():
            if isinstance(arg, str) and any(
                code in arg.lower() for code in transient_codes
            ):
                return True
        return False

    def execute_sql_query(
        self,
        sql_endpoint: str,
        query: str,
        database: str = "Metadata",
        max_rows: Optional[int] = None,
    ) -> QueryResult:
        """Execute a SQL query against a Fabric SQL endpoint (Warehouse or Lakehouse).

        This is a convenience method that creates an independent connection, executes
        the query, and closes the connection. Safe for concurrent use — each call
        gets its own connection.

        Args:
            sql_endpoint: The SQL endpoint URL
                (e.g., "abc-123.datawarehouse.fabric.microsoft.com")
            query: SQL query to execute (SELECT, SHOW, DESCRIBE, etc.)
            database: Database name to connect to (default: "Metadata")

        Returns:
            QueryResult containing the query results

        Example:
            ```python
            result = sql_service.execute_sql_query(
                sql_endpoint="abc-123.datawarehouse.fabric.microsoft.com",
                query="SELECT TOP 10 * FROM sales",
                database="sales_db"
            )
            ```
        """
        connection = self._create_connection(sql_endpoint, database)
        try:
            return self._execute_query_with_connection(
                connection, query, sql_endpoint, database, max_rows
            )
        finally:
            try:
                connection.close()
            except Exception:
                pass

    def execute_sql_statement(
        self,
        sql_endpoint: str,
        statement: str,
        database: str = "Metadata",
        allow_ddl: bool = False,
    ) -> Dict[str, Any]:
        """Execute a DML SQL statement against a Fabric SQL endpoint (Warehouse or Lakehouse).

        This is a convenience method that creates an independent connection, executes
        the statement, and closes the connection. Safe for concurrent use — each call
        gets its own connection.

        Args:
            sql_endpoint: The SQL endpoint URL
                (e.g., "abc-123.datawarehouse.fabric.microsoft.com")
            statement: DML SQL statement to execute (INSERT, UPDATE, DELETE, MERGE)
            database: Database name to connect to (default: "Metadata")
            allow_ddl: If True, allow DDL statements (CREATE/ALTER/DROP/TRUNCATE).
                DDL is supported only on Warehouse SQL endpoints.

        Returns:
            Dictionary with execution status and affected rows

        Example:
            ```python
            result = sql_service.execute_sql_statement(
                sql_endpoint="abc-123.datawarehouse.fabric.microsoft.com",
                statement="INSERT INTO sales VALUES (1, 100.00)",
                database="sales_db"
            )
            ```
        """
        connection = self._create_connection(sql_endpoint, database)
        try:
            return self._execute_statement_with_connection(
                connection, statement, allow_ddl=allow_ddl
            )
        finally:
            try:
                connection.close()
            except Exception:
                pass

    def get_tables(self, schema: str = "dbo") -> List[str]:
        """Get list of tables in the specified schema.

        Args:
            schema: Schema name (default: "dbo")

        Returns:
            List of table names

        Example:
            ```python
            tables = sql_service.get_tables("sales")

            for table in tables:
                print(table)
            ```
        """
        query = f"""
        SELECT TABLE_NAME 
        FROM INFORMATION_SCHEMA.TABLES 
        WHERE TABLE_SCHEMA = '{schema}' 
        AND TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_NAME
        """

        result = self.execute_query(query)
        if result.status == "success":
            return [row["TABLE_NAME"] for row in result.data]
        return []

    def get_table_schema(
        self, table_name: str, schema: str = "dbo"
    ) -> List[Dict[str, Any]]:
        """Get schema information for a specific table.

        Args:
            table_name: Name of the table
            schema: Schema name (default: "dbo")

        Returns:
            List of column information dictionaries

        Example:
            ```python
            schema_info = sql_service.get_table_schema("customers", "sales")

            for column in schema_info:
                print(f"{column['COLUMN_NAME']}: {column['DATA_TYPE']}")
            ```
        """
        query = f"""
        SELECT 
            COLUMN_NAME,
            DATA_TYPE,
            IS_NULLABLE,
            COLUMN_DEFAULT,
            CHARACTER_MAXIMUM_LENGTH,
            NUMERIC_PRECISION,
            NUMERIC_SCALE
        FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{schema}' 
        AND TABLE_NAME = '{table_name}'
        ORDER BY ORDINAL_POSITION
        """

        result = self.execute_query(query)
        if result.status == "success":
            return result.data
        return []

    def is_connected(self) -> bool:
        """Check if connected to the database.

        Returns:
            True if connected, False otherwise

        Example:
            ```python
            if sql_service.is_connected():
                print("Connected to warehouse")
            else:
                print("Not connected")
            ```
        """
        if not self._connection:
            return False

        try:
            # Test connection with a simple query
            cursor = self._connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            return True
        except:
            return False

    def close(self) -> None:
        """Close the database connection.

        Example:
            ```python
            sql_service.close()
            ```
        """
        if self._connection:
            try:
                self._connection.close()
                logger.info("SQL connection closed")
            except Exception as exc:
                logger.warning(f"Error closing connection: {exc}")
            finally:
                self._connection = None

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
