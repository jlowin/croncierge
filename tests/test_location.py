import asyncio
import json
from unittest.mock import AsyncMock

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
        DagsterDeployment(URL, "feeds", plus=True)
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
    assert "dagster-cloud-api-token" not in headers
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


async def test_plus_publish_wait_then_refresh(graph, monkeypatch):
    calls, replies = graph
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    dagster = DagsterDeployment(URL, "feeds", plus=True, token=TOKEN)
    replies.extend(
        [
            location("croncierge_refresh"),
            {"__typename": "LaunchRunSuccess", "run": {"runId": "run-1"}},
            {"__typename": "Run", "runId": "run-1", "status": "STARTED"},
            {"__typename": "Run", "runId": "run-1", "status": "SUCCESS"},
            {"__typename": "WorkspaceEntry", "locationName": "feeds"},
        ]
    )
    await dagster.materialize_state()
    assert len(calls) == 4
    sleep.assert_awaited_once()
    await dagster.refresh()
    for headers, request in calls:
        assert headers["dagster-cloud-api-token"] == TOKEN
        assert "authorization" not in headers
        assert TOKEN not in str(request)
    assert calls[1][1]["variables"] == {
        "params": {
            "selector": {
                "repositoryLocationName": "feeds",
                "repositoryName": "repo",
                "pipelineName": "croncierge_refresh",
            }
        }
    }
    assert calls[2][1]["variables"] == calls[3][1]["variables"] == {"id": "run-1"}
    assert "refreshDefsState(locationName: $location)" in calls[4][1]["query"]
    assert calls[4][1]["variables"] == {"location": "feeds"}


@pytest.mark.parametrize(
    "replies",
    [
        [location("wrong_job")],
        [location("croncierge_refresh"), {"__typename": "UnauthorizedError"}],
        *[
            [
                location("croncierge_refresh"),
                {"__typename": "LaunchRunSuccess", "run": {"runId": "run-1"}},
                {"__typename": "Run", "runId": run_id, "status": status},
            ]
            for run_id, status in [
                ("run-1", "FAILURE"),
                ("run-2", "SUCCESS"),
                ("run-1", "CANCELED"),
            ]
        ],
    ],
)
async def test_publication_fails_closed(graph, replies):
    calls, responses = graph
    responses.extend(replies)
    with pytest.raises(RuntimeError):
        await DagsterDeployment(
            URL, "feeds", token=TOKEN, plus=True
        ).materialize_state()
    assert len(calls) == len(replies)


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
    ("plus", "response"),
    [
        (False, {"__typename": "ReloadNotSupported"}),
        (False, location() | {"locationOrLoadError": {"__typename": "PythonError"}}),
        (True, {"__typename": "RefreshDefsStateError", "message": TOKEN}),
        (True, {"__typename": "WorkspaceEntry", "locationName": "other"}),
        (
            True,
            httpx2.Response(
                200,
                json={
                    "data": {
                        "result": {
                            "__typename": "WorkspaceEntry",
                            "locationName": "feeds",
                        }
                    },
                    "errors": [{"message": TOKEN}],
                },
            ),
        ),
        (
            True,
            httpx2.Response(307, headers={"location": "https://other.example.org/"}),
        ),
        (True, httpx2.Response(401, text=TOKEN)),
        (True, httpx2.Response(200, text=TOKEN)),
    ],
)
async def test_refresh_rejection_is_safe(graph, plus, response, caplog):
    calls, replies = graph
    replies.append(response)
    with pytest.raises(RuntimeError) as exc:
        await DagsterDeployment(URL, "feeds", plus=plus, token=TOKEN).refresh()
    assert len(calls) == 1
    assert TOKEN not in str(exc.value) + caplog.text


async def test_publication_timeout_does_not_reload_or_relaunch(graph, monkeypatch):
    calls, replies = graph
    replies.extend(
        [
            location("croncierge_refresh"),
            {"__typename": "LaunchRunSuccess", "run": {"runId": "slow"}},
            {"__typename": "Run", "runId": "slow", "status": "QUEUED"},
        ]
    )
    timeout = asyncio.timeout
    deadline = timeout(None)
    sleep = asyncio.sleep

    async def expire(seconds):
        deadline.reschedule(0)
        await sleep(0)

    monkeypatch.setattr(
        asyncio, "timeout", lambda t: deadline if t == 120 else timeout(t)
    )
    monkeypatch.setattr(asyncio, "sleep", expire)
    with pytest.raises(RuntimeError, match="Timed out"):
        await DagsterDeployment(URL, "feeds").materialize_state()
    assert len(calls) == 3
