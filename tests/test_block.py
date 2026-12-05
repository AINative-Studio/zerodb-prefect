"""
Tests for zerodb-prefect ZeroDBBlock.

Uses mocked HTTP responses -- no real API calls.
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
        mock_resp.json.return_value = {"inserted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.write_path("/results/run-1", {"status": "done"})
        assert result == {"inserted": 1}

        # Verify request URL and body -- Refs #11353: project-scoped route,
        # not the flat /api/v1/public/tables/insert route (404s).
        call_args = mock_session.post.call_args
        url = call_args[0][0]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/test-project/"
            "database/tables/prefect_results/rows"
        )
        assert "/api/v1/public/" not in url
        body = call_args[1]["json"]
        assert body["row_data"]["path"] == "/results/run-1"
        assert json.loads(body["row_data"]["content"]) == {"status": "done"}
        assert body["row_data"]["content_type"] == "dict"

    def test_write_string(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"inserted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/text", "hello world")
        body = mock_session.post.call_args[1]["json"]
        assert body["row_data"]["content"] == "hello world"
        assert body["row_data"]["content_type"] == "str"

    def test_write_bytes(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"inserted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/binary", b"raw bytes")
        body = mock_session.post.call_args[1]["json"]
        assert body["row_data"]["content"] == "raw bytes"
        assert body["row_data"]["content_type"] == "bytes"

    def test_write_list(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"inserted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/list", [1, 2, 3])
        body = mock_session.post.call_args[1]["json"]
        assert json.loads(body["row_data"]["content"]) == [1, 2, 3]
        assert body["row_data"]["content_type"] == "list"

    def test_write_int(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"inserted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        block.write_path("/results/num", 42)
        body = mock_session.post.call_args[1]["json"]
        assert body["row_data"]["content"] == "42"
        assert body["row_data"]["content_type"] == "int"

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
            "rows": [{"path": "/r/1", "content": '{"status": "done"}', "content_type": "dict"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/1")
        assert result == {"status": "done"}

    def test_read_list(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/r/2", "content": "[1, 2, 3]", "content_type": "list"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/2")
        assert result == [1, 2, 3]

    def test_read_string(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/r/3", "content": "hello", "content_type": "str"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/3")
        assert result == "hello"

    def test_read_not_found(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rows": []}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/missing")
        assert result is None

    def test_read_data_key_fallback(self, block, mock_session):
        """Some responses use 'data' instead of 'rows'."""
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{"path": "/r/4", "content": '42', "content_type": "int"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/4")
        assert result == 42

    def test_read_real_row_data_shape(self, block, mock_session):
        """Refs #11353: the real API nests fields under `row_data`."""
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": [{
                "row_id": "r1",
                "row_data": {"path": "/r/6", "content": "99", "content_type": "int"},
            }]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/6")
        assert result == 99

    def test_read_invalid_json_returns_raw(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/r/5", "content": "not-json{", "content_type": "dict"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/5")
        assert result == "not-json{"

    def test_read_bool_type(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/r/6", "content": "true", "content_type": "bool"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        result = block.read_path("/r/6")
        assert result is True

    def test_read_float_type(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/r/7", "content": "3.14", "content_type": "float"}]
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
        mock_resp.json.return_value = {"rows": [{"path": "/r/1"}]}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        assert block.exists("/r/1") is True

    def test_exists_false(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rows": []}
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
        mock_resp.json.return_value = {"deleted": 1}
        mock_resp.raise_for_status = MagicMock()
        mock_session.request.return_value = mock_resp

        result = block.delete_path("/r/1")
        assert result == {"deleted": 1}

        args, kwargs = mock_session.request.call_args
        assert args[0] == "DELETE"
        assert args[1] == (
            "https://api.ainative.studio/api/v1/projects/test-project/"
            "database/tables/prefect_results/rows/bulk"
        )
        assert "/api/v1/public/" not in args[1]
        assert kwargs["json"]["filter"] == {"path": {"$eq": "/r/1"}}


# ---------------------------------------------------------------------------
# list_paths
# ---------------------------------------------------------------------------

class TestListPaths:
    def test_list_all(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "rows": [{"path": "/a"}, {"path": "/b"}, {"path": "/c"}]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths()
        assert paths == ["/a", "/b", "/c"]

    def test_list_with_prefix(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rows": [{"path": "/results/a"}]}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths(prefix="/results/")
        url = mock_session.post.call_args[0][0]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/test-project/"
            "database/tables/prefect_results/query"
        )
        assert "/api/v1/public/" not in url
        body = mock_session.post.call_args[1]["json"]
        assert body["filter"] == {"path": {"$regex": "^/results/"}}

    def test_list_empty(self, block, mock_session):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"rows": []}
        mock_resp.raise_for_status = MagicMock()
        mock_session.post.return_value = mock_resp

        paths = block.list_paths()
        assert paths == []
