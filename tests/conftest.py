"""Shared fixtures: no developer environment leaks in, and HTTP is mocked at the network boundary."""

import tempfile
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest
import respx
from support import API_KEY, API_VERSION, BASE_URL, PROJECT, ClientFactory

from agno_photon import PhotonClient

PHOTON_ENVIRONMENT = (
    "PHOTON_PROJECT_ID",
    "PHOTON_API_KEY",
    "PHOTON_API_VERSION",
    "PHOTON_API_URL",
    "PHOTON_AGENT_USER_ID",
    "PHOTON_WEBHOOK_SECRET",
)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """No PHOTON_* variables from the developer's shell, no Agno telemetry, and temporary directories
    inside tmp_path."""
    for name in PHOTON_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AGNO_TELEMETRY", "false")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))


@pytest.fixture
def photon() -> Iterator[respx.MockRouter]:
    """Every HTTP request httpx makes: the Photon API and attachment origins. Unrouted requests fail."""
    with respx.mock(assert_all_called=False) as router:
        yield router


@pytest.fixture
async def make_client() -> AsyncIterator[ClientFactory]:
    """Build clients for the test project and close them afterwards."""
    clients: list[PhotonClient] = []

    def make(**overrides: Any) -> PhotonClient:
        options: dict[str, Any] = {
            "project_id": PROJECT,
            "api_version": API_VERSION,
            "auth": API_KEY,
            "base_url": BASE_URL,
            **overrides,
        }
        client = PhotonClient(options.pop("project_id"), **options)
        clients.append(client)
        return client

    yield make
    for client in clients:
        client.close()
        await client.aclose()


@pytest.fixture
def client(make_client: ClientFactory) -> PhotonClient:
    return make_client()
