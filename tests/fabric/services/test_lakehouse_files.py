"""Unit tests for FabricLakehouseFileService."""

from pathlib import Path
from unittest.mock import Mock

import pytest

from ms_fabric_mcp_server.services.lakehouse_files import \
    FabricLakehouseFileService


@pytest.mark.unit
class TestFabricLakehouseFileService:
    def test_list_files_paginates(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response_one = Mock()
        response_one.status_code = 200
        response_one.ok = True
        response_one.json.return_value = {
            "paths": [{"name": "Files/raw/file1.csv"}],
            "continuation": "token-1",
        }
        response_two = Mock()
        response_two.status_code = 200
        response_two.ok = True
        response_two.json.return_value = {
            "paths": [{"name": "Files/raw/file2.csv"}],
        }

        session.request.side_effect = [response_one, response_two]

        results = service.list_files("ws-1", "lh-1", path="raw", recursive=True)

        assert len(results) == 2
        assert results[0]["name"] == "Files/raw/file1.csv"
        assert results[1]["name"] == "Files/raw/file2.csv"

        assert session.request.call_count == 2
        first_call = session.request.call_args_list[0].kwargs["url"]
        second_call = session.request.call_args_list[1].kwargs["url"]
        assert "resource=filesystem" in first_call
        assert "directory=lh-1%2FFiles%2Fraw" in first_call
        assert "recursive=true" in first_call
        assert "continuation=token-1" in second_call

    def test_list_files_strips_files_prefix(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response = Mock()
        response.status_code = 200
        response.ok = True
        response.json.return_value = {"paths": []}
        session.request.return_value = response

        service.list_files("ws-1", "lh-1", path="Files/raw", recursive=True)

        request_url = session.request.call_args.kwargs["url"]
        assert "directory=lh-1%2FFiles%2Fraw" in request_url
        assert "lh-1%2FFiles%2FFiles%2Fraw" not in request_url

    def test_list_files_strips_duplicate_files_prefix(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response = Mock()
        response.status_code = 200
        response.ok = True
        response.json.return_value = {"paths": []}
        session.request.return_value = response

        service.list_files("ws-1", "lh-1", path="Files/Files/raw", recursive=True)

        request_url = session.request.call_args.kwargs["url"]
        assert "directory=lh-1%2FFiles%2Fraw" in request_url
        assert "lh-1%2FFiles%2FFiles%2Fraw" not in request_url

    def test_upload_file_writes_and_flushes(self, mock_fabric_client, tmp_path: Path):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        sample = tmp_path / "sample.csv"
        sample.write_text("a,b\n1,2\n")

        responses = []
        for _ in range(3):
            response = Mock()
            response.status_code = 200
            response.ok = True
            response.json.return_value = {}
            responses.append(response)

        session.request.side_effect = responses

        result = service.upload_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            local_file_path=str(sample),
            destination_path="raw/sample.csv",
            create_missing_directories=False,
        )

        assert result["path"] == "raw/sample.csv"
        assert result["size_bytes"] > 0
        assert session.request.call_count == 3

        create_url = session.request.call_args_list[0].kwargs["url"]
        append_url = session.request.call_args_list[1].kwargs["url"]
        flush_url = session.request.call_args_list[2].kwargs["url"]
        assert "resource=file" in create_url
        assert "action=append" in append_url
        assert "action=flush" in flush_url

    def test_upload_uses_incremental_offsets(self, mock_fabric_client, tmp_path):
        service = FabricLakehouseFileService(mock_fabric_client)
        service._request = Mock()
        size = 4 * 1024 * 1024
        path = tmp_path / "data"
        path.write_bytes(b"x" * (size + 1))
        service.upload_file(
            "ws", "lh", str(path), "data", create_missing_directories=False
        )
        _, first, last, flush = service._request.call_args_list
        assert len(first.kwargs["data"]) == size
        assert last.kwargs["data"] == b"x" and f"position={size}" in last.args[1]
        assert f"position={size+1}" in flush.args[1]

    def test_upload_file_strips_files_prefix(self, mock_fabric_client, tmp_path: Path):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        sample = tmp_path / "sample.csv"
        sample.write_text("a,b\n1,2\n")

        responses = []
        for _ in range(3):
            response = Mock()
            response.status_code = 200
            response.ok = True
            response.json.return_value = {}
            responses.append(response)

        session.request.side_effect = responses

        result = service.upload_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            local_file_path=str(sample),
            destination_path="Files/raw/sample.csv",
            create_missing_directories=False,
        )

        assert result["path"] == "raw/sample.csv"
        create_url = session.request.call_args_list[0].kwargs["url"]
        assert "/Files/raw/sample.csv" in create_url
        assert "/Files/Files/raw/sample.csv" not in create_url

    def test_upload_file_strips_duplicate_files_prefix(
        self, mock_fabric_client, tmp_path: Path
    ):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        sample = tmp_path / "sample.csv"
        sample.write_text("a,b\n1,2\n")

        responses = []
        for _ in range(3):
            response = Mock()
            response.status_code = 200
            response.ok = True
            response.json.return_value = {}
            responses.append(response)

        session.request.side_effect = responses

        result = service.upload_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            local_file_path=str(sample),
            destination_path="Files/Files/raw/sample.csv",
            create_missing_directories=False,
        )

        assert result["path"] == "raw/sample.csv"
        create_url = session.request.call_args_list[0].kwargs["url"]
        assert "/Files/raw/sample.csv" in create_url
        assert "/Files/Files/raw/sample.csv" not in create_url

    def test_upload_file_strips_embedded_duplicate_files_prefix(
        self, mock_fabric_client, tmp_path: Path
    ):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        sample = tmp_path / "sample.csv"
        sample.write_text("a,b\n1,2\n")

        responses = []
        for _ in range(3):
            response = Mock()
            response.status_code = 200
            response.ok = True
            response.json.return_value = {}
            responses.append(response)

        session.request.side_effect = responses

        result = service.upload_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            local_file_path=str(sample),
            destination_path="mcp_tools_test/Files/mcp_tools_test/sample.csv",
            create_missing_directories=False,
        )

        assert result["path"] == "mcp_tools_test/sample.csv"
        create_url = session.request.call_args_list[0].kwargs["url"]
        assert "/Files/mcp_tools_test/sample.csv" in create_url
        assert "/Files/mcp_tools_test/Files/mcp_tools_test/sample.csv" not in create_url

    def test_upload_file_create_directories_avoids_files_double_nesting(
        self, mock_fabric_client, tmp_path: Path
    ):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        sample = tmp_path / "sample.csv"
        sample.write_text("a,b\n1,2\n")

        responses = []
        for _ in range(4):
            response = Mock()
            response.status_code = 200
            response.ok = True
            response.json.return_value = {}
            responses.append(response)

        session.request.side_effect = responses

        result = service.upload_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            local_file_path=str(sample),
            destination_path="mcp_test/file.txt",
            create_missing_directories=True,
        )

        assert result["path"] == "mcp_test/file.txt"
        urls = [call.kwargs["url"] for call in session.request.call_args_list]
        assert any("/Files/mcp_test?resource=directory" in url for url in urls)
        assert any("/Files/mcp_test/file.txt?resource=file" in url for url in urls)
        assert all("/Files/mcp_test/Files/mcp_test" not in url for url in urls)

    def test_delete_file_recursive(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response = Mock()
        response.status_code = 200
        response.ok = True
        response.json.return_value = {}
        session.request.return_value = response

        service.delete_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            path="raw",
            recursive=True,
        )

        assert session.request.call_count == 1
        delete_url = session.request.call_args.kwargs["url"]
        assert "recursive=true" in delete_url

    def test_delete_file_strips_files_prefix(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response = Mock()
        response.status_code = 200
        response.ok = True
        response.json.return_value = {}
        session.request.return_value = response

        service.delete_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            path="Files/raw",
            recursive=False,
        )

        delete_url = session.request.call_args.kwargs["url"]
        assert "/Files/raw" in delete_url
        assert "/Files/Files/raw" not in delete_url

    def test_delete_file_strips_duplicate_files_prefix(self, mock_fabric_client):
        service = FabricLakehouseFileService(mock_fabric_client)
        mock_fabric_client.get_auth_token = Mock(return_value="token")
        session = Mock()
        mock_fabric_client._session = session

        response = Mock()
        response.status_code = 200
        response.ok = True
        response.json.return_value = {}
        session.request.return_value = response

        service.delete_file(
            workspace_id="ws-1",
            lakehouse_id="lh-1",
            path="Files/Files/raw",
            recursive=False,
        )

        delete_url = session.request.call_args.kwargs["url"]
        assert "/Files/raw" in delete_url
        assert "/Files/Files/raw" not in delete_url
