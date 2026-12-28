import json

import httpx2
import pytest

from croncierge._location import DagsterDeployment

URL = "https://example.org/workspace/graphql"
TOKEN = "private-token"


def location(*jobs, schedules=(), sensors=()):
    return {
        "__typename": "WorkspaceLocationEntry",
        "loadStatus": "LOADED",
        "name": "feeds",
        "locationOrLoadError": {
            "__typename": "RepositoryLocation",
            "repositories": [
                {
                    "name": "repo",
                    "jobs": [{"name": n} for n in jobs],
                    "schedules": [{"name": n} for n in schedules],
                    "sensors": [{"name": n} for n in sensors],
                }
            ],
        },
    }


@pytest.fixture
def graph(monkeypatch):
    calls = []
    replies = []

    def respond(request):
        assert str(request.url) == URL
        calls.append((request.headers, json.loads(request.content)))
        result = replies.pop(0)
        if isinstance(result, httpx2.Response):
            return result
        return httpx2.Response(200, json={"data": {"result": result}})

    class Offline(httpx2.AsyncClient):
        def __init__(self, **kwargs):
            assert not kwargs["trust_env"]
            super().__init__(transport=httpx2.MockTransport(respond), **kwargs)

    monkeypatch.setattr(httpx2, "AsyncClient", Offline)
    return calls, replies


@pytest.mark.parametrize(
    "url",
    [
        "http://example.org/graphql",
        "ftp://localhost",
        "http://localhost@evil.test/graphql",
        "http://localhost.example.org",
        "https://user:private-token@example.org",
        "https://example.org/graphql?key=private-token",
        "https://example.org/#private-token",
        "/graphql",
    ],
)
def test_operator_url_only(url):
    with pytest.raises(ValueError) as exc:
        DagsterDeployment(url, "feeds")
    assert TOKEN not in str(exc.value)


def test_configuration():
    for host in ["127.0.0.1", "localhost", "[::1]"]:
        DagsterDeployment(f"http://{host}:3000/graphql", "feeds")
    with pytest.raises(ValueError):
        DagsterDeployment(URL, "feeds", token="bad\r\nheader")
    with pytest.raises(ValueError):
        DagsterDeployment(URL, " ")


async def test_reload_and_verify_exact_generation(graph):
    calls, replies = graph
    dagster = DagsterDeployment(URL, "feeds", token=TOKEN)
    assert TOKEN not in repr(dagster)
    current = location("latest", schedules=["s2"], sensors=["poll"])
    replies.extend([current] * 5 + [location("__ASSET_JOB")])
    await dagster.refresh()
    headers, request = calls[0]
    assert headers["authorization"] == f"Bearer {TOKEN}"
    assert (
        "reloadRepositoryLocation(repositoryLocationName: $location)"
        in request["query"]
    )
    assert request["variables"] == {"location": "feeds"}
    assert await dagster.verify({"latest"}, schedules={"s2"}, sensors={"poll"})
    assert not await dagster.verify({"latest"}, schedules={"s1"})
    assert not await dagster.verify({"latest"}, sensors=set())
    assert not await dagster.verify(set())
    assert await dagster.verify(set(), schedules=set(), sensors=set())
    assert "workspaceLocationEntryOrError(name: $location)" in calls[1][1]["query"]


@pytest.mark.parametrize(
    "response",
    [
        location() | {"name": "other"},
        location() | {"loadStatus": "LOADING"},
        location() | {"locationOrLoadError": {"__typename": "PythonError"}},
        location()
        | {
            "locationOrLoadError": {
                "__typename": "RepositoryLocation",
                "repositories": [],
            }
        },
        location()
        | {
            "locationOrLoadError": {
                "__typename": "RepositoryLocation",
                "repositories": [{"name": "repo"}],
            }
        },
    ],
)
async def test_unavailable_location_is_not_empty(graph, response):
    graph[1].append(response)
    with pytest.raises(RuntimeError):
        await DagsterDeployment(URL, "feeds").verify(set())


@pytest.mark.parametrize(
    "response",
    [
        {"__typename": "ReloadNotSupported"},
        location() | {"locationOrLoadError": {"__typename": "PythonError"}},
        {"__typename": "ReloadError", "message": TOKEN},
        location() | {"name": "other"},
        httpx2.Response(
            200, json={"data": {"result": location()}, "errors": [{"message": TOKEN}]}
        ),
        httpx2.Response(307, headers={"location": "https://other.example.org/"}),
        httpx2.Response(401, text=TOKEN),
        httpx2.Response(200, text=TOKEN),
    ],
)
async def test_refresh_rejection_is_safe(graph, response, caplog):
    calls, replies = graph
    replies.append(response)
    with pytest.raises(RuntimeError) as exc:
        await DagsterDeployment(URL, "feeds", token=TOKEN).refresh()
    assert len(calls) == 1
    assert TOKEN not in str(exc.value) + caplog.text
