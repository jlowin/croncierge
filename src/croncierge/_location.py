"""Operator-only GraphQL controls for one dedicated Croncierge code location."""

import asyncio
from dataclasses import KW_ONLY, dataclass, field
from typing import Any

import httpx2

_RELOAD = """
mutation Reload($location: String!) {
  result: reloadRepositoryLocation(repositoryLocationName: $location) {
    __typename
    ... on WorkspaceLocationEntry { name locationOrLoadError { __typename } }
  }
}
"""

# Dagster+ pins state versions. See dagster-io/skills, dagster-expert,
# references/components/state-backed/using.md, "Code Location Reloads".
_REFRESH = """
mutation Refresh($location: String!) {
  result: refreshDefsState(locationName: $location) {
    __typename
    ... on WorkspaceEntry { locationName }
  }
}
"""

_LOCATION = """
query Location($location: String!) {
  result: workspaceLocationEntryOrError(name: $location) {
    __typename
    ... on WorkspaceLocationEntry {
      name loadStatus
      locationOrLoadError {
        __typename
        ... on RepositoryLocation {
          repositories { name jobs { name } schedules { name } sensors { name } }
        }
      }
    }
  }
}
"""

_LAUNCH = """
mutation Publish($params: ExecutionParams!) {
  result: launchRun(executionParams: $params) {
    __typename
    ... on LaunchRunSuccess { run { runId } }
  }
}
"""

_STATUS = """
query Status($id: ID!) {
  result: runOrError(runId: $id) {
    __typename
    ... on Run { runId status }
  }
}
"""


def _names(items: Any) -> set[str]:
    if isinstance(items, list) and all(
        isinstance(item, dict) and isinstance(item.get("name"), str) and item["name"]
        for item in items
    ):
        return {item["name"] for item in items}
    raise RuntimeError("Invalid Dagster definitions response.")


@dataclass(frozen=True, slots=True)
class DagsterDeployment:
    """Full GraphQL endpoint and dedicated location. An OSS token uses Bearer auth."""

    url: str = field(repr=False)
    location: str
    _: KW_ONLY
    token: str | None = field(default=None, repr=False)
    plus: bool = False

    def __post_init__(self) -> None:
        try:
            url = httpx2.URL(self.url)
        except (httpx2.InvalidURL, ValueError):
            raise ValueError("Invalid Dagster GraphQL URL.") from None
        local = url.scheme == "http" and url.host in {"localhost", "127.0.0.1", "::1"}
        if (
            not url.host
            or (url.scheme != "https" and not local)
            or url.userinfo
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "Use a credential-free HTTPS Dagster URL (HTTP only on loopback)."
            )
        if not self.location.strip():
            raise ValueError("A Dagster code location is required.")
        if self.plus and not self.token:
            raise ValueError("Dagster+ requires an API token.")
        if self.token is not None and (
            not self.token.isascii()
            or not self.token.isprintable()
            or not self.token.strip()
            or self.token != self.token.strip()
        ):
            raise ValueError("Invalid Dagster token.")

    async def _request(self, query: str, **variables: Any) -> dict[str, Any]:
        headers = {}
        if self.token:
            if self.plus:
                headers["Dagster-Cloud-Api-Token"] = self.token
            else:
                headers["Authorization"] = f"Bearer {self.token}"
        try:
            async with (
                asyncio.timeout(45),
                httpx2.AsyncClient(
                    timeout=40, follow_redirects=False, trust_env=False
                ) as client,
            ):
                response = await client.post(
                    self.url,
                    headers=headers,
                    json={"query": query, "variables": variables},
                )
                response.raise_for_status()
                payload = response.json()
        except (httpx2.HTTPError, TimeoutError, ValueError):
            # Transport errors, headers and GraphQL errors can contain credentials.
            raise RuntimeError("Dagster GraphQL request failed.") from None
        match payload:
            case {"data": {"result": dict() as result}} if not payload.get("errors"):
                return result
        raise RuntimeError("Dagster GraphQL returned errors or invalid data.")

    async def refresh(self) -> None:
        """Request a reload of already published definitions. Verify separately."""
        result = await self._request(
            _REFRESH if self.plus else _RELOAD, location=self.location
        )
        if self.plus:
            if (
                result.get("__typename") == "WorkspaceEntry"
                and result.get("locationName") == self.location
            ):
                return
        else:
            match result:
                case {
                    "__typename": "WorkspaceLocationEntry",
                    "name": self.location,
                    "locationOrLoadError": {"__typename": "RepositoryLocation"},
                }:
                    return
        raise RuntimeError("Dagster did not accept the code location refresh.")

    async def _repository(self) -> dict[str, Any]:
        match await self._request(_LOCATION, location=self.location):
            case {
                "__typename": "WorkspaceLocationEntry",
                "name": self.location,
                "loadStatus": "LOADED",
                "locationOrLoadError": {
                    "__typename": "RepositoryLocation",
                    "repositories": [{"name": str(name)} as repository],
                },
            } if name:
                return repository
        raise RuntimeError("Expected a loaded Dagster location with one repository.")

    async def verify(
        self,
        expected: set[str],
        *,
        schedules: set[str] | None = None,
        sensors: set[str] | None = None,
    ) -> bool:
        """Check exact visible definitions, including removal of old generations."""
        repository = await self._repository()
        return (
            _names(repository.get("jobs")) - {"__ASSET_JOB"} == expected
            and (schedules is None or _names(repository.get("schedules")) == schedules)
            and (sensors is None or _names(repository.get("sensors")) == sensors)
        )

    async def materialize_state(self) -> None:
        """Publish component state via the fixed operator job before refreshing."""
        try:
            async with asyncio.timeout(120):
                repository = await self._repository()
                if "croncierge_refresh" not in _names(repository.get("jobs")):
                    raise RuntimeError("Dagster state publication job is missing.")
                selector = {
                    "repositoryLocationName": self.location,
                    "repositoryName": repository["name"],
                    "pipelineName": "croncierge_refresh",
                }
                match await self._request(_LAUNCH, params={"selector": selector}):
                    case {
                        "__typename": "LaunchRunSuccess",
                        "run": {"runId": str(run_id)},
                    } if run_id:
                        await self._wait(run_id)
                    case _:
                        raise RuntimeError(
                            "Dagster state publication was not launched."
                        )
        except TimeoutError:
            raise RuntimeError(
                "Timed out waiting for Dagster state publication."
            ) from None

    async def _wait(self, run_id: str) -> None:
        while True:
            run = await self._request(_STATUS, id=run_id)
            if run.get("__typename") != "Run" or run.get("runId") != run_id:
                raise RuntimeError("Could not read Dagster state publication run.")
            match run.get("status"):
                case "SUCCESS":
                    return
                case "QUEUED" | "NOT_STARTED" | "STARTING" | "STARTED" | "MANAGED":
                    await asyncio.sleep(2)
                case _:
                    raise RuntimeError("Dagster state publication did not succeed.")
