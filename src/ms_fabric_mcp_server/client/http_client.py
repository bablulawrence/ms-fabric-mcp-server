# ABOUTME: HTTP client for Microsoft Fabric API operations with retry and tracing.
# ABOUTME: Uses DefaultAzureCredential for authentication and provides centralized error handling.
"""HTTP client for Microsoft Fabric API operations with OpenTelemetry instrumentation."""

import logging
import time
from typing import Any, Callable, Dict, Iterator, Optional
from urllib.parse import parse_qs, urlencode, urlsplit

import requests
from azure.identity import DefaultAzureCredential
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import FabricConfig
from .exceptions import (FabricAPIError, FabricAuthError, FabricConfigError,
                         FabricConnectionError, FabricError,
                         FabricOperationPendingError,
                         FabricOperationResultError, FabricRateLimitError)

# Optional: OpenTelemetry instrumentation
try:
    from opentelemetry import trace
    from opentelemetry.trace import Status, StatusCode

    OTEL_AVAILABLE = True
except ImportError:
    OTEL_AVAILABLE = False


logger = logging.getLogger(__name__)


class FabricClient:
    """HTTP client for Microsoft Fabric API operations.

    This client provides authenticated HTTP access to Fabric REST API with:
    - Azure Identity authentication (DefaultAzureCredential)
    - Automatic retry with exponential backoff for transient failures
    - Request/response logging and tracing via OpenTelemetry
    - Thread-safe session management
    - Centralized error handling

    Example:
        ```python
        from ms_fabric_mcp_server.client import FabricConfig, FabricClient

        config = FabricConfig.from_environment()
        client = FabricClient(config)

        response = client.make_api_request("GET", "workspaces")
        workspaces = response.json()
        ```
    """

    def __init__(self, config: FabricConfig):
        """Initialize the Fabric client.

        Args:
            config: Configuration settings for the client
        """
        self.config = config
        self.invalidate_names: Callable[[], None] | None = None
        self._credential = None
        self._session = None
        self._tracer = None

        # Initialize OpenTelemetry tracer if available
        if OTEL_AVAILABLE:
            self._tracer = trace.get_tracer(__name__)

        # Initialize session with retry strategy
        self._setup_session()

        # Initialize Azure credential
        self._setup_credential()

        logger.info("FabricClient initialized successfully")

    def _setup_session(self) -> None:
        """Set up HTTP session with retry strategy."""
        self._session = requests.Session()

        # Configure retry strategy
        retry_strategy = Retry(
            total=self.config.MAX_RETRIES,
            backoff_factor=self.config.RETRY_BACKOFF,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS", "PUT", "DELETE"],
            raise_on_status=False,
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)
        # The polling loop owns Retry-After and its deadline, not urllib3.
        self._session.mount(
            f"{self.config.BASE_URL.rstrip('/')}/operations/",
            HTTPAdapter(max_retries=0),
        )
        self._session.mount(
            f"{self.config.POWERBI_BASE_URL.rstrip('/')}/groups/",
            HTTPAdapter(max_retries=0),
        )

        logger.debug(
            f"HTTP session configured with retry strategy "
            f"(max_retries={self.config.MAX_RETRIES}, backoff={self.config.RETRY_BACKOFF})"
        )

    def _setup_credential(self) -> None:
        """Set up Azure credential based on configuration."""
        try:
            # Use DefaultAzureCredential for consistency
            self._credential = DefaultAzureCredential()
            logger.debug("Using DefaultAzureCredential for authentication")
        except Exception as exc:
            logger.error(f"Failed to set up Azure credential: {exc}")
            raise FabricConfigError(f"Failed to configure authentication: {exc}")

    def get_auth_token(self, scopes: Optional[list[str]] = None) -> str:
        """Get fresh authentication token.

        Returns:
            Valid authentication token

        Raises:
            FabricAuthError: If authentication fails
        """
        try:
            logger.debug("Acquiring authentication token")
            token_scopes = scopes or self.config.SCOPES
            token_result = self._credential.get_token(*token_scopes)

            logger.debug("Authentication token acquired successfully")
            return token_result.token

        except Exception as exc:
            logger.error(f"Authentication failed: {exc}")
            raise FabricAuthError(f"Failed to acquire authentication token: {exc}")

    def _get_auth_headers(self, scopes: Optional[list[str]] = None) -> Dict[str, str]:
        """Get authentication headers for API requests.

        Returns:
            Dictionary containing authorization and content-type headers
        """
        token = self.get_auth_token(scopes)
        return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def make_api_request(
        self,
        method: str,
        endpoint: str,
        payload: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        headers: Optional[Dict[str, str]] = None,
        wait_for_lro: bool = False,
    ) -> requests.Response:
        """Make authenticated API request with error handling and tracing.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE)
            endpoint: API endpoint URL (absolute or relative to base URL)
            payload: Request payload for POST/PUT requests
            timeout: Request timeout in seconds (uses config default if not specified)
            headers: Additional headers to include
            wait_for_lro: If True, wait for Fabric long-running operation completion

        Returns:
            Response object

        Raises:
            FabricAPIError: For API-related errors
            FabricConnectionError: For connection-related errors
            FabricRateLimitError: For rate limiting errors

        Example:
            ```python
            response = client.make_api_request("GET", "workspaces")
            response = client.make_api_request(
                "POST",
                "workspaces/abc-123/items",
                payload={"displayName": "My Notebook", "type": "Notebook"}
            )
            ```
        """
        # Build full URL if endpoint is relative
        if not endpoint.startswith("http"):
            endpoint = f"{self.config.BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"

        # Prepare headers
        request_headers = self._get_auth_headers()
        if headers:
            request_headers.update(headers)

        # Use default timeout if not specified
        request_timeout = timeout or self.config.API_CALL_TIMEOUT

        # Create span for tracing if available
        if self._tracer:
            with self._tracer.start_as_current_span(
                f"fabric.{method.lower()}",
                attributes={
                    "http.method": method.upper(),
                    "http.url": endpoint,
                    "fabric.api.version": "v1",
                },
            ) as span:
                response = self._execute_request(
                    method, endpoint, payload, request_headers, request_timeout, span
                )
                return (
                    self._handle_lro_response(response, endpoint)
                    if wait_for_lro and response.status_code == 202
                    else response
                )
        else:
            response = self._execute_request(
                method, endpoint, payload, request_headers, request_timeout
            )
            return (
                self._handle_lro_response(response, endpoint)
                if wait_for_lro and response.status_code == 202
                else response
            )

    def iter_pages(
        self, endpoint: str, continuation_token: Optional[str] = None
    ) -> Iterator[tuple[list[dict[str, Any]], Optional[str]]]:
        """Yield Fabric collection pages without changing the original query filters."""
        seen = set()
        separator = "&" if "?" in endpoint else "?"
        while True:
            url = endpoint
            if continuation_token:
                seen.add(continuation_token)
                url += separator + urlencode({"continuationToken": continuation_token})
            page = self.make_api_request("GET", url).json()
            continuation_token = page.get("continuationToken")
            if not continuation_token and page.get("continuationUri"):
                query = parse_qs(urlsplit(page["continuationUri"]).query)
                if not query.get("continuationToken"):
                    raise FabricError(
                        "Fabric continuation URI has no continuation token"
                    )
                continuation_token = query["continuationToken"][0]
            if continuation_token in seen:
                raise FabricError("Fabric returned a repeated continuation token")
            yield page["value"], continuation_token
            if not continuation_token:
                break

    def make_powerbi_request(
        self,
        method: str,
        endpoint: str,
        payload: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> requests.Response:
        """Make authenticated Power BI REST API request."""
        if not endpoint.startswith("http"):
            endpoint = (
                f"{self.config.POWERBI_BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"
            )

        request_headers = self._get_auth_headers(self.config.POWERBI_SCOPES)
        if headers:
            request_headers.update(headers)

        request_timeout = self.config.POWERBI_API_CALL_TIMEOUT
        if timeout is not None:
            request_timeout = min(request_timeout, timeout)
        return self._execute_request(
            method, endpoint, payload, request_headers, request_timeout
        )

    def _execute_request(
        self,
        method: str,
        endpoint: str,
        payload: Optional[Dict[str, Any]],
        headers: Dict[str, str],
        timeout: float,
        span=None,
    ) -> requests.Response:
        """Execute HTTP request with error handling.

        Args:
            method: HTTP method
            endpoint: Full URL
            payload: Request payload
            headers: Request headers
            timeout: Request timeout
            span: Optional OpenTelemetry span for tracing

        Returns:
            Response object
        """
        logger.debug(f"Making {method} request to: {endpoint}")

        try:
            response = self._session.request(
                method=method.upper(),
                url=endpoint,
                json=payload,
                headers=headers,
                timeout=timeout,
            )

            if (
                self.invalidate_names
                and method.upper() not in ("GET", "HEAD")
                and not urlsplit(endpoint).path.endswith("/getDefinition")
            ):
                self.invalidate_names()
            logger.debug(f"Response: {response.status_code}")

            # Add response attributes to span if available
            if span and OTEL_AVAILABLE:
                span.set_attribute("http.status_code", response.status_code)
                if response.ok:
                    span.set_status(Status(StatusCode.OK))

            # Handle the response
            self.handle_api_errors(response)
            return response

        except requests.exceptions.Timeout as exc:
            logger.error(f"Request timeout after {timeout}s: {exc}")
            if span and OTEL_AVAILABLE:
                span.set_status(Status(StatusCode.ERROR, "Request timeout"))
                span.record_exception(exc)
            raise FabricConnectionError(f"Request timeout after {timeout} seconds")

        except requests.exceptions.ConnectionError as exc:
            logger.error(f"Connection error: {exc}")
            if span and OTEL_AVAILABLE:
                span.set_status(Status(StatusCode.ERROR, "Connection error"))
                span.record_exception(exc)
            raise FabricConnectionError(f"Connection failed: {exc}")

        except (FabricAPIError, FabricRateLimitError) as exc:
            # Re-raise our custom exceptions
            if span and OTEL_AVAILABLE:
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                span.record_exception(exc)
            raise

        except Exception as exc:
            logger.error(f"Unexpected error during API request: {exc}")
            if span and OTEL_AVAILABLE:
                span.set_status(Status(StatusCode.ERROR, "Unexpected error"))
                span.record_exception(exc)
            raise FabricError(f"Unexpected error: {exc}")

    def _handle_lro_response(
        self, initial_response: requests.Response, endpoint: str = ""
    ) -> requests.Response:
        """Poll Fabric long-running operations until completion."""
        operation_id = initial_response.headers.get("x-ms-operation-id")
        if not operation_id:
            path = urlsplit(initial_response.headers.get("Location", "")).path.rstrip(
                "/"
            )
            if path.rpartition("/")[0].split("/")[-1] == "operations":
                operation_id = path.rsplit("/", 1)[-1]
        if not operation_id:
            if urlsplit(endpoint).path.endswith("/items"):
                # The creation service verifies a returned item ID with a separate GET.
                return initial_response
            raise FabricError(
                "Fabric accepted the request without an operation ID. Check the item before retrying."
            )

        logger.info("Long running operation started (%s)", operation_id)
        poll_endpoint = f"operations/{operation_id}"

        deadline = time.monotonic() + self.config.LRO_WAIT_TIMEOUT
        response = initial_response
        while True:
            delay = response.headers.get("Retry-After", "")
            retry_after = int(delay) if delay.isdigit() else 2
            if time.monotonic() + retry_after >= deadline:
                raise FabricOperationPendingError(operation_id, retry_after)
            time.sleep(retry_after)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise FabricOperationPendingError(operation_id, 0)
            try:
                response = self.make_api_request(
                    "GET",
                    poll_endpoint,
                    timeout=min(remaining, self.config.API_CALL_TIMEOUT),
                )
            except FabricRateLimitError as exc:
                raise FabricOperationPendingError(
                    operation_id, exc.retry_after or 2
                ) from exc
            except FabricConnectionError as exc:
                raise FabricOperationPendingError(operation_id, 2) from exc
            except FabricAPIError as exc:
                if exc.status_code >= 500:
                    raise FabricOperationPendingError(operation_id, 2) from exc
                raise
            if response.status_code == 202:
                continue
            state = response.json()
            status = state.get("status")
            if status == "Succeeded":
                if self.invalidate_names and not urlsplit(endpoint).path.endswith(
                    "/getDefinition"
                ):
                    self.invalidate_names()
                if not response.headers.get("Location"):
                    creation = urlsplit(endpoint).path.endswith(
                        ("/items", "/dataPipelines", "/dataflows", "/lakehouses")
                    )
                    if creation:
                        try:
                            receipt = initial_response.json()
                        except ValueError:
                            receipt = None
                        if isinstance(receipt, dict) and receipt.get("id"):
                            return initial_response
                    if not creation and not urlsplit(endpoint).path.endswith(
                        "/getDefinition"
                    ):
                        return response
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise FabricOperationResultError(operation_id, "deadline reached")
                try:
                    return self.make_api_request(
                        "GET",
                        f"{poll_endpoint}/result",
                        timeout=min(remaining, self.config.API_CALL_TIMEOUT),
                    )
                except FabricError as exc:
                    raise FabricOperationResultError(operation_id, str(exc)) from exc
            if status in ("Failed", "Canceled", "Cancelled"):
                raise FabricError(
                    f"Operation {operation_id} {status}: {state.get('error', '')}"
                )
            if status not in ("NotStarted", "Running", "InProgress", "Undefined"):
                raise FabricError(
                    f"Operation {operation_id} returned unknown status {status!r}"
                )

    def handle_api_errors(self, response: requests.Response) -> None:
        """Centralized API error handling and custom exceptions.

        Args:
            response: HTTP response object

        Raises:
            FabricRateLimitError: For 429 status codes
            FabricAPIError: For other error status codes
        """
        if response.status_code == 429:
            # Handle rate limiting
            retry_after = response.headers.get("Retry-After")
            retry_after_int = (
                int(retry_after) if retry_after and retry_after.isdigit() else None
            )
            logger.warning(f"Rate limit exceeded, retry after: {retry_after_int}")
            raise FabricRateLimitError(retry_after_int)

        if not response.ok:
            # Try to extract error message from response
            try:
                error_data = response.json()
                error_message = error_data.get("error", {}).get(
                    "message", response.text
                )
            except (ValueError, KeyError):
                error_message = response.text or f"HTTP {response.status_code}"

            logger.error(f"API error {response.status_code}: {error_message}")
            raise FabricAPIError(
                status_code=response.status_code,
                message=error_message,
                response_body=response.text[:1000],  # Limit response body size
            )

    def close(self) -> None:
        """Close the HTTP session and cleanup resources."""
        if self._session:
            self._session.close()
            logger.debug("HTTP session closed")

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
