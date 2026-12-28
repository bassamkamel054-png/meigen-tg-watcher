#!/usr/bin/env python3
"""Create the GitHub repo, push this project, set Actions secrets,
dispatch the workflow once, and report the run result.

Reads everything from environment variables; never prints a token.
Required: GITHUB_TOKEN, TG_BOT_TOKEN, TG_CHANNEL_ID
Optional: GITHUB_OWNER, REPO_NAME (default meigen-tg-watcher),
          REPO_PRIVATE (default false — see README about Actions minutes),
          MEIGEN_API_KEY, SEND_ON_FIRST_RUN (default false)

Classic PAT scopes that cover all of this: repo, workflow.
Fine-grained PATs need Contents/Actions/Secrets/Workflows read-write on
the repo, and may not be able to create a brand-new repository at all;
if creation fails with 403/404, create the empty repo once or use a
classic PAT, then re-run (this script is idempotent).
"""

from __future__ import annotations

import base64
import os
import sys
import time
from pathlib import Path

import requests
from nacl import encoding, public

API = "https://api.github.com"
ROOT = Path(__file__).resolve().parent.parent
FILES = [
    ".github/workflows/watch.yml",
    "watcher.py",
    "requirements.txt",
    "requirements-bootstrap.txt",
    "seen.json",
    "README.md",
    ".gitignore",
    "scripts/bootstrap_github.py",
    "tests/test_watcher.py",
]


def env(name: str, required: bool = False, default: str = "") -> str:
    value = os.environ.get(name, default).strip()
    if required and not value:
        sys.exit(f"Missing required environment variable: {name}")
    return value


class GitHub:
    def __init__(self, token: str) -> None:
        self.s = requests.Session()
        self.s.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }
        )

    def call(self, method: str, path: str, **kw) -> requests.Response:
        resp = self.s.request(method, API + path, timeout=30, **kw)
        return resp

    def must(self, method: str, path: str, ok=(200, 201), **kw) -> dict:
        resp = self.call(method, path, **kw)
        if resp.status_code not in ok:
            sys.exit(
                f"GitHub {method} {path} -> HTTP {resp.status_code}: "
                f"{resp.text[:500]}"
            )
        return resp.json() if resp.content else {}


def encrypt_secret(public_key_b64: str, value: str) -> str:
    key = public.PublicKey(public_key_b64.encode(), encoding.Base64Encoder())
    sealed = public.SealedBox(key).encrypt(value.encode())
    return base64.b64encode(sealed).decode()


def main() -> int:
    gh = GitHub(env("GITHUB_TOKEN", required=True))
    tg_token = env("TG_BOT_TOKEN", required=True)
    tg_channel = env("TG_CHANNEL_ID", required=True)
    meigen_key = env("MEIGEN_API_KEY")
    repo_name = env("REPO_NAME", default="meigen-tg-watcher")
    private = env("REPO_PRIVATE", default="false").lower() in {"1", "true", "yes"}

    me = gh.must("GET", "/user")
    owner = env("GITHUB_OWNER", default=me["login"])
    print(f"Authenticated as {me['login']}; target repo {owner}/{repo_name} "
          f"({'private' if private else 'public'})")

    existing = gh.call("GET", f"/repos/{owner}/{repo_name}")
    if existing.status_code == 200:
        repo = existing.json()
        print("Repository already exists; reusing it.")
    else:
        body = {
            "name": repo_name,
            "private": private,
            "description": "Watch MeiGen gallery, post new images + prompts to Telegram",
            "auto_init": False,
        }
        if owner.lower() == me["login"].lower():
            repo = gh.must("POST", "/user/repos", json=body)
        else:
            repo = gh.must("POST", f"/orgs/{owner}/repos", json=body)
        print(f"Created {repo['html_url']}")
    branch = repo.get("default_branch") or "main"

    for rel in FILES:
        path = ROOT / rel
        if not path.exists():
            print(f"skip missing {rel}")
            continue
        content = base64.b64encode(path.read_bytes()).decode()
        current = gh.call(
            "GET", f"/repos/{owner}/{repo_name}/contents/{rel}",
            params={"ref": branch},
        )
        payload = {
            "message": f"chore: add/update {rel}",
            "content": content,
            "branch": branch,
        }
        if current.status_code == 200:
            payload["sha"] = current.json()["sha"]
            if current.json().get("content", "").replace("\n", "") == content:
                print(f"unchanged {rel}")
                continue
        gh.must(
            "PUT", f"/repos/{owner}/{repo_name}/contents/{rel}",
            ok=(200, 201), json=payload,
        )
        print(f"pushed {rel}")

    key = gh.must("GET", f"/repos/{owner}/{repo_name}/actions/secrets/public-key")
    secrets = {"TG_BOT_TOKEN": tg_token, "TG_CHANNEL_ID": tg_channel}
    if meigen_key:
        secrets["MEIGEN_API_KEY"] = meigen_key
    for name, value in secrets.items():
        gh.must(
            "PUT", f"/repos/{owner}/{repo_name}/actions/secrets/{name}",
            ok=(201, 204),
            json={
                "encrypted_value": encrypt_secret(key["key"], value),
                "key_id": key["key_id"],
            },
        )
        print(f"secret set: {name}")

    send_first = env("SEND_ON_FIRST_RUN").lower() in {"1", "true", "yes"}
    gh.must(
        "POST",
        f"/repos/{owner}/{repo_name}/actions/workflows/watch.yml/dispatches",
        ok=(204,),
        json={
            "ref": branch,
            "inputs": {
                "send_on_first_run": send_first,
                "dry_run": False,
            },
        },
    )
    print("workflow_dispatch sent; waiting for the run to appear…")

    run = None
    for _ in range(30):
        time.sleep(5)
        data = gh.must(
            "GET", f"/repos/{owner}/{repo_name}/actions/runs",
            params={"event": "workflow_dispatch", "per_page": 1},
        )
        runs = data.get("workflow_runs", [])
        if runs:
            run = runs[0]
            if run["status"] == "completed":
                break
            print(f"run {run['id']}: {run['status']}")
    if run:
        print(f"Latest run: {run['html_url']}")
        print(f"status={run['status']} conclusion={run.get('conclusion')}")
        return 0 if run.get("conclusion") in ("success", None) else 1
    print("Run did not appear in time; check the Actions tab.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
