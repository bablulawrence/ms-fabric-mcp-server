"""Tests for Fabric HTTP client."""

from unittest.mock import MagicMock, Mock, patch

import pytest
import requests


@pytest.mark.unit
class TestFabricClient:
    """Test suite for FabricClient class."""

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_client_initialization(self, mock_credential_class, mock_fabric_config):
        """Test basic client initialization."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        client = FabricClient(mock_fabric_config)

        assert client.config == mock_fabric_config
        mock_credential_class.assert_called_once()

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_client_setup_session(self, mock_credential_class, mock_fabric_config):
        """Test that HTTP session is configured with retry strategy."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        client = FabricClient(mock_fabric_config)

        assert client._session is not None
        assert isinstance(client._session, requests.Session)

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_get_auth_token(
        self, mock_credential_class, mock_fabric_config, mock_azure_credential
    ):
        """Test authentication token retrieval."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        token = client.get_auth_token()

        assert token == "mock_access_token_12345"
        mock_azure_credential.get_token.assert_called_once()

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_make_api_request_success(
        self,
        mock_credential_class,
        mock_fabric_config,
        mock_azure_credential,
        mock_requests_response,
    ):
        """Test successful API request."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        # Mock session.request
        response = mock_requests_response(200, {"value": []})
        client._session.request = Mock(return_value=response)

        result = client.make_api_request("GET", "workspaces")

        assert result.status_code == 200
        client._session.request.assert_called_once()

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_make_api_request_with_payload(
        self,
        mock_credential_class,
        mock_fabric_config,
        mock_azure_credential,
        mock_requests_response,
    ):
        """Test API request with JSON payload."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        response = mock_requests_response(201, {"id": "new-item"})
        client._session.request = Mock(return_value=response)

        payload = {"displayName": "Test Item"}
        result = client.make_api_request("POST", "items", payload=payload)

        assert result.status_code == 201
        call_args = client._session.request.call_args
        assert call_args.kwargs["json"] == payload

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_handle_api_error_404(
        self,
        mock_credential_class,
        mock_fabric_config,
        mock_azure_credential,
        mock_requests_response,
    ):
        """Test handling 404 errors."""
        from ms_fabric_mcp_server.client.exceptions import FabricAPIError
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        response = mock_requests_response(404, None)
        response.text = "Not found"
        client._session.request = Mock(return_value=response)

        with pytest.raises(FabricAPIError):
            client.make_api_request("GET", "workspaces/nonexistent")

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_handle_rate_limit_error(
        self, mock_credential_class, mock_fabric_config, mock_azure_credential
    ):
        """Test handling rate limit (429) errors."""
        from ms_fabric_mcp_server.client.exceptions import FabricRateLimitError
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        # Create 429 response
        response = Mock()
        response.status_code = 429
        response.ok = False
        response.headers = {"Retry-After": "60"}
        client._session.request = Mock(return_value=response)

        with pytest.raises(FabricRateLimitError):
            client.make_api_request("GET", "workspaces")

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_handle_connection_error(
        self, mock_credential_class, mock_fabric_config, mock_azure_credential
    ):
        """Test handling connection errors."""
        from ms_fabric_mcp_server.client.exceptions import \
            FabricConnectionError
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        # Simulate connection error
        client._session.request = Mock(
            side_effect=requests.exceptions.ConnectionError("Network error")
        )

        with pytest.raises(FabricConnectionError):
            client.make_api_request("GET", "workspaces")

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_handle_timeout_error(
        self, mock_credential_class, mock_fabric_config, mock_azure_credential
    ):
        """Test handling timeout errors."""
        from ms_fabric_mcp_server.client.exceptions import \
            FabricConnectionError
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        # Simulate timeout
        client._session.request = Mock(
            side_effect=requests.exceptions.Timeout("Request timeout")
        )

        with pytest.raises(FabricConnectionError):
            client.make_api_request("GET", "workspaces")

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_url_construction_relative(
        self,
        mock_credential_class,
        mock_fabric_config,
        mock_azure_credential,
        mock_requests_response,
    ):
        """Test URL construction for relative endpoints."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        response = mock_requests_response(200, {})
        client._session.request = Mock(return_value=response)

        client.make_api_request("GET", "workspaces")

        call_args = client._session.request.call_args
        url = call_args.kwargs["url"]
        assert url.startswith(mock_fabric_config.BASE_URL)
        assert "workspaces" in url

    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_url_construction_absolute(
        self,
        mock_credential_class,
        mock_fabric_config,
        mock_azure_credential,
        mock_requests_response,
    ):
        """Test URL construction for absolute URLs."""
        from ms_fabric_mcp_server.client.http_client import FabricClient

        mock_credential_class.return_value = mock_azure_credential
        client = FabricClient(mock_fabric_config)

        response = mock_requests_response(200, {})
        client._session.request = Mock(return_value=response)

        absolute_url = "https://custom.api.com/resource"
        client.make_api_request("GET", absolute_url)

        call_args = client._session.request.call_args
        assert call_args.kwargs["url"] == absolute_url

    @patch("ms_fabric_mcp_server.client.http_client.time.sleep")
    def test_pipeline_edit_waits_for_failure_without_replaying(
        self, sleep, mock_fabric_config, mock_requests_response
    ):
        from ms_fabric_mcp_server.client.exceptions import FabricError
        from ms_fabric_mcp_server.client.http_client import FabricClient
        from ms_fabric_mcp_server.services.pipeline import \
            FabricPipelineService

        with patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential"):
            client = FabricClient(mock_fabric_config)
        accepted = mock_requests_response(202)
        accepted.headers = {"x-ms-operation-id": "op", "Retry-After": "5"}
        client._session.request = Mock(
            side_effect=[
                accepted,
                mock_requests_response(
                    200, {"status": "Failed", "error": "invalid activity"}
                ),
            ]
        )
        with pytest.raises(FabricError, match="op.*invalid activity"):
            FabricPipelineService(client, Mock(), Mock())._update_pipeline_definition(
                "ws", "pipe", {}
            )
        sleep.assert_called_once_with(5)
        assert [c.kwargs["method"] for c in client._session.request.call_args_list] == [
            "POST",
            "GET",
        ]

    @patch("ms_fabric_mcp_server.client.http_client.time.sleep")
    def test_lro_location_only_and_result(
        self, sleep, mock_fabric_client, mock_requests_response
    ):
        accepted = mock_requests_response(202)
        accepted.headers = {
            "Location": "https://api.fabric.microsoft.com/v1/operations/job",
            "Retry-After": "1",
        }
        completed = mock_requests_response(200, {"status": "Succeeded"})
        completed.headers = {
            "Location": "https://api.fabric.microsoft.com/v1/operations/job/result"
        }
        result = mock_requests_response(200, {"id": "item"})
        mock_fabric_client.make_api_request.side_effect = [completed, result]
        assert mock_fabric_client._handle_lro_response(accepted) is result
        assert [
            c.args[1] for c in mock_fabric_client.make_api_request.call_args_list
        ] == ["operations/job", "operations/job/result"]
        sleep.assert_called_once_with(1)

    @patch("ms_fabric_mcp_server.client.http_client.time.sleep")
    def test_lro_stops_before_late_poll(
        self, sleep, mock_fabric_client, mock_requests_response
    ):
        from ms_fabric_mcp_server.client.exceptions import FabricError

        mock_fabric_client.config.LRO_WAIT_TIMEOUT = 10
        accepted = mock_requests_response(202)
        accepted.headers = {"x-ms-operation-id": "op-42", "Retry-After": "2"}
        running = mock_requests_response(200, {"status": "Running"})
        running.headers = {"Retry-After": "60"}
        mock_fabric_client.make_api_request.side_effect = [
            running,
            mock_requests_response(200, {"status": "Succeeded"}),
        ]
        with pytest.raises(FabricError, match="op-42") as exc:
            mock_fabric_client._handle_lro_response(accepted)
        assert exc.value.operation_id == "op-42"
        sleep.assert_called_once_with(2)

    @pytest.mark.parametrize("poll", [False, True])
    @patch("ms_fabric_mcp_server.client.http_client.DefaultAzureCredential")
    def test_creation_receipt_without_result_location(
        self, credential, mock_fabric_config, mock_requests_response, poll
    ):
        from ms_fabric_mcp_server.client.http_client import FabricClient
        from ms_fabric_mcp_server.services.item import FabricItemService

        client = FabricClient(mock_fabric_config)
        body = {"displayName": "N", "type": "Notebook"}
        accepted = mock_requests_response(202, {"id": "nb"})
        responses = [accepted]
        if poll:
            accepted.headers = {"x-ms-operation-id": "op", "Retry-After": "0"}
            responses.append(mock_requests_response(200, {"status": "Succeeded"}))
        responses.append(mock_requests_response(200, dict(body, id="nb")))
        client._session.request = Mock(side_effect=responses)
        assert FabricItemService(client).create_item("ws", body).id == "nb"
        assert client._session.request.call_args.kwargs["url"].endswith("/items/nb")

    @patch("ms_fabric_mcp_server.client.http_client.time.sleep")
    def test_result_failure_preserves_success(
        self, sleep, mock_fabric_client, mock_requests_response
    ):
        from ms_fabric_mcp_server.client.exceptions import (
            FabricConnectionError, FabricOperationResultError)

        accepted = mock_requests_response(202)
        accepted.headers = {"x-ms-operation-id": "op1"}
        completed = mock_requests_response(200, {"status": "Succeeded"})
        completed.headers = {
            "Location": "https://api.fabric.microsoft.com/v1/operations/op1/result"
        }
        mock_fabric_client.make_api_request.side_effect = [
            completed,
            FabricConnectionError("timeout"),
        ]
        with pytest.raises(FabricOperationResultError, match="succeeded") as exc:
            mock_fabric_client._handle_lro_response(accepted)
        assert exc.value.operation_id == "op1"


@pytest.mark.unit
class TestFabricClientExports:
    """Test Fabric client exports."""

    def test_client_exported_from_fabric_module(self):
        """Test that FabricClient is exported from fabric module."""
        from ms_fabric_mcp_server import FabricClient

        assert FabricClient is not None
