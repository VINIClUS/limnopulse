import argparse
import json
import os
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

WORKFLOWS_DIR = Path(__file__).resolve().parents[2] / "ops/novu/workflows"
API_URL = "https://api.novu.co"
COMPARED_FIELDS = (
    "workflowId",
    "name",
    "description",
    "active",
    "validatePayload",
    "severity",
    "tags",
    "payloadSchema",
)


class NovuError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


def request(method: str, path: str, secret_key: str, body: object | None = None) -> Any:
    outgoing = urllib.request.Request(
        API_URL + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "Authorization": f"ApiKey {secret_key}",
            "Content-Type": "application/json",
            "User-Agent": "limnopulse-workflows",
        },
    )
    try:
        with urllib.request.urlopen(outgoing, timeout=30) as response:
            content = response.read()
    except urllib.error.HTTPError as error:
        raise NovuError(error.code, error.read().decode(errors="replace")[:500]) from error
    return json.loads(content)["data"] if content else None


def load_definitions(directory: Path = WORKFLOWS_DIR) -> list[dict[str, Any]]:
    return [
        json.loads(path.read_text(encoding="utf-8")) for path in sorted(directory.glob("*.json"))
    ]


def _without_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _without_nulls(item) for key, item in value.items() if item is not None}
    return value


def effective_preferences(preferences: dict[str, Any]) -> dict[str, Any]:
    chosen = (
        preferences.get("user") or preferences.get("workflow") or preferences.get("default") or {}
    )
    everything = {"enabled": True, "readOnly": False, **(chosen.get("all") or {})}
    exceptions = {
        channel: setting["enabled"]
        for channel, setting in (chosen.get("channels") or {}).items()
        if setting["enabled"] != everything["enabled"]
    }
    return {"all": everything, "exceptions": exceptions}


def normalized(workflow: dict[str, Any]) -> dict[str, Any]:
    result = {field: workflow.get(field) for field in COMPARED_FIELDS}
    result["preferences"] = effective_preferences(workflow["preferences"])
    result["steps"] = [
        {
            "name": step["name"],
            "type": step["type"],
            "controlValues": _without_nulls(step["controlValues"]),
        }
        for step in workflow["steps"]
    ]
    return result


def drift(definition: dict[str, Any], remote: dict[str, Any] | None) -> list[str]:
    if remote is None:
        return ["missing"]
    expected, actual = normalized(definition), normalized(remote)
    return [field for field in expected if expected[field] != actual[field]]


def content_issues(remote: dict[str, Any]) -> list[str]:
    return [
        f"{step['name']}.{control}: {issue['message']}"
        for step in remote["steps"]
        for control, issues in (step.get("issues") or {}).get("controls", {}).items()
        for issue in issues
    ]


def fetch(workflow_id: str, secret_key: str) -> dict[str, Any] | None:
    try:
        found: dict[str, Any] = request("GET", f"/v2/workflows/{workflow_id}", secret_key)
    except NovuError as error:
        if error.status == 404:
            return None
        raise
    return found


def apply(definition: dict[str, Any], secret_key: str) -> str:
    workflow_id = definition["workflowId"]
    remote = fetch(workflow_id, secret_key)
    if not drift(definition, remote):
        return "unchanged"
    if remote is None:
        request("POST", "/v2/workflows", secret_key, {**definition, "__source": "dashboard"})
        return "created"
    step_ids = {step["name"]: step["_id"] for step in remote["steps"]}
    steps = [
        {**step, "_id": step_ids[step["name"]]} if step["name"] in step_ids else step
        for step in definition["steps"]
    ]
    request(
        "PUT",
        f"/v2/workflows/{workflow_id}",
        secret_key,
        {**definition, "steps": steps, "origin": remote["origin"]},
    )
    return "updated"


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("apply")
    commands.add_parser("check")
    publish = commands.add_parser("publish")
    publish.add_argument("--target-environment-id", required=True)
    args = parser.parse_args()
    secret_key = os.environ["NOVU_SECRET_KEY"]
    failed = False
    for definition in load_definitions():
        workflow_id = definition["workflowId"]
        if args.command == "apply":
            print(f"{workflow_id}: {apply(definition, secret_key)}")
        remote = fetch(workflow_id, secret_key)
        differences = drift(definition, remote)
        if remote is not None:
            differences += content_issues(remote)
        if differences:
            failed = True
            print(f"{workflow_id}: not in sync: {'; '.join(differences)}")
        elif args.command == "publish":
            request(
                "PUT",
                f"/v2/workflows/{workflow_id}/sync",
                secret_key,
                {"targetEnvironmentId": args.target_environment_id},
            )
            print(f"{workflow_id}: published")
        else:
            print(f"{workflow_id}: in sync")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
