"""
Tests for zerodb-prefect ZeroDBBlock.

Uses mocked HTTP responses -- no real API calls.

core#11353: the real ZeroDB API is project-scoped
(/api/v1/projects/{project_id}/database/tables/{table}/...). The flat
/api/v1/public/tables/insert|query|delete routes used before this fix do
not exist and 404 against the live API, so these tests assert both the
corrected URL shape and the real request/response body shape
(row_data / MongoDB-style filter / data[]).
"""

import json
import os
from unittest.mock import MagicMock, patch, call

import pytest

os.environ.setdefault("ZERODB_API_KEY", "test-key-000")
os.environ.setdefault("ZERODB_PROJECT_ID", "test-project-000")

from zerodb_prefect.block import ZeroDBBlock


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_session():
    with patch("zerodb_prefect.block.requests.Session") as MockSession:
        session = MagicMock()
        MockSession.return_value = session
        yield session


@pytest.fixture
def block(mock_session):
    return ZeroDBBlock(api_key="test-key", project_id="test-project")


# ---------------------------------------------------------------------------
# Constructor
# ---------------------------------------------------------------------------

class TestConstructor:
    def test_default_table(self, block):
        assert block.table == "prefect_results"

    def test_custom_table(self, mock_session):
        b = ZeroDBBlock(api_key="k", project_id="p", table="my_results")
        assert b.table == "my_results"

    def test_custom_base_url(self, mock_session):
        b = ZeroDBBlock(api_key="k", project_id="p", base_url="https://custom.api")
        assert b._base_url == "https://custom.api"


# ---------------------------------------------------------------------------
# write_path
# ---------------------------------------------------------------------------

class TestWritePath:
    def test_write_dict(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"row_id": "r1"}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.write_path("/results/run-1", {"status": "done"})
        assert result == {"row_id": "r1"}

        # Verify project-scoped URL and row_data body shape.
        call_args = mock_session.post.call_args
        url = call_args[0][0]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/test-project"
            "/database/tables/prefect_results/rows"
        )
        assert "/api/v1/public/tables/insert" not in url
        body = call_args[1]["json"]
        row = body["row_data"]
        assert row["path"] == "/results/run-1"
        assert json.loads(row["content"]) == {"status": "done"}
        assert row["content_type"] == "dict"

    def test_write_string(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"row_id": "r1"}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/text", "hello world")
        row = mock_session.post.call_args[1]["json"]["row_data"]
        assert row["content"] == "hello world"
        assert row["content_type"] == "str"

    def test_write_bytes(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"row_id": "r1"}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/binary", b"raw bytes")
        row = mock_session.post.call_args[1]["json"]["row_data"]
        assert row["content"] == "raw bytes"
        assert row["content_type"] == "bytes"

    def test_write_list(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"row_id": "r1"}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/list", [1, 2, 3])
        row = mock_session.post.call_args[1]["json"]["row_data"]
        assert json.loads(row["content"]) == [1, 2, 3]
        assert row["content_type"] == "list"

    def test_write_int(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"row_id": "r1"}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/num", 42)
        row = mock_session.post.call_args[1]["json"]["row_data"]
        assert row["content"] == "42"
        assert row["content_type"] == "int"

    def test_write_raises_on_http_error(self, block, mock_session):
        import requests
        mock_resp = MagicMock()
        mock_resp.raise_for_status.side_effect = requests.HTTPError("500")
        mock_session.post.return_value = mock_resp

        with pytest.raises(requests.HTTPError):
            block.write_path("/fail", {"x": 1})


# ---------------------------------------------------------------------------
# read_path
# ---------------------------------------------------------------------------

class TestReadPath:
    def test_read_dict(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/1", "content": '{"status": "done"}', "content_type": "dict"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/1")
        assert result == {"status": "done"}

        url = mock_session.post.call_args[0][0]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/test-project"
            "/database/tables/prefect_results/query"
        )
        body = mock_session.post.call_args[1]["json"]
        assert body["filter"] == {"path": {"$eq": "/r/1"}}

    def test_read_list(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/2", "content": "[1, 2, 3]", "content_type": "list"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/2")
        assert result == [1, 2, 3]

    def test_read_string(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/3", "content": "hello", "content_type": "str"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/3")
        assert result == "hello"

    def test_read_not_found(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": []}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/missing")
        assert result is None

    def test_read_invalid_json_returns_raw(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/5", "content": "not-json{", "content_type": "dict"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/5")
        assert result == "not-json{"

    def test_read_bool_type(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/6", "content": "true", "content_type": "bool"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/6")
        assert result is True

    def test_read_float_type(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"row_data": {"path": "/r/7", "content": "3.14", "content_type": "float"}}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/7")
        assert result == 3.14


# ---------------------------------------------------------------------------
# exists
# ---------------------------------------------------------------------------

class TestExists:
    def test_exists_true(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": [{"row_data": {"path": "/r/1"}}]}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        assert block.exists("/r/1") is True

    def test_exists_false(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": []}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        assert block.exists("/missing") is False

    def test_exists_error_returns_false(self, block, mock_session):
        import requests
        mock_session.post.side_effect = requests.RequestException("fail")
        assert block.exists("/err") is False


# ---------------------------------------------------------------------------
# delete_path
# ---------------------------------------------------------------------------

class TestDeletePath:
    def test_delete(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"deleted_count": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.delete.return_value = mock_resp

        result = block.delete_path("/r/1")
        assert result == {"deleted_count": 1}

        url = mock_session.delete.call_args[0][0]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/test-project"
            "/database/tables/prefect_results/rows/bulk"
        )
        assert "/api/v1/public/tables/delete" not in url
        body = mock_session.delete.call_args[1]["json"]
        assert body["filter"] == {"path": {"$eq": "/r/1"}}


# ---------------------------------------------------------------------------
# list_paths
# ---------------------------------------------------------------------------

class TestListPaths:
    def test_list_all(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [
                {"row_data": {"path": "/a"}},
                {"row_data": {"path": "/b"}},
                {"row_data": {"path": "/c"}},
            ]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths()
        assert paths == ["/a", "/b", "/c"]

    def test_list_with_prefix(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": [{"row_data": {"path": "/results/a"}}]}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths(prefix="/results/")
        body = mock_session.post.call_args[1]["json"]
        # "startswith" has no direct MongoDB-style operator -- translated
        # to an anchored $regex with the same semantics (core#11353).
        assert body["filter"] == {"path": {"$regex": "^/results/"}}

    def test_list_empty(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"data": []}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths()
        assert paths == []
