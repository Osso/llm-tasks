#!/usr/bin/python3 -I
"""Prepare and operate llm-tasks releases through Release Manager."""

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

HOST = "sakuin"
APP = "llm-tasks"
META = ("1", "llm-tasks service")
REPO = Path(__file__).resolve().parent
STAGING = Path("/syncthing/AgentShared") / APP
RELEASES = Path("/opt/release-manager/releases")
CLIENT = "/opt/release-manager/bin/release-manager"
SIGNER = Path("/opt/pi-project/models/capability.sock")
BINARY = Path("bin/lt")
JOB_ID = r"[A-Za-z0-9_-]+"


def require(ok, message):
    if not ok:
        sys.exit(message)


def is_digest(value):
    return isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value)


def client(*args, expected=None):
    env = {
        "RM_URL": "https://releases.localdomain:9443",
        "SSL_CERT_FILE": "/etc/release-manager/nas-ca.pem",
    }
    if expected is not None:
        env["RM_EXPECT_DIGEST"] = expected
    return subprocess.run([CLIENT, "client", *args], env=env, capture_output=True)


def manifest_digest(tree, revision, *, local=False):
    args = ("manifest", tree, revision, *META)
    if local:
        result = subprocess.run(
            ["release-manager", "client", *args], capture_output=True
        )
    else:
        result = client(*args)
    require(result.returncode == 0, f"Cannot generate manifest for {tree}")
    return "sha256:" + hashlib.sha256(result.stdout).hexdigest()


def verify_layout(tree):
    for path, mode in (
        (tree, stat.S_IFDIR | 0o755),
        (tree / "bin", stat.S_IFDIR | 0o755),
        (tree / BINARY, stat.S_IFREG | 0o755),
    ):
        require(
            path.lstat().st_mode == mode, f"Expected {stat.S_IMODE(mode):04o}: {path}"
        )
    require(
        set(tree.iterdir()) == {tree / "bin"}
        and set((tree / "bin").iterdir()) == {tree / BINARY},
        f"Expected only {BINARY} in {tree}",
    )


def git(*args):
    return subprocess.check_output(["git", *args], cwd=REPO, text=True).strip()


def nix_build(revision, link):
    subprocess.run(
        [
            "nix",
            "--extra-experimental-features",
            "nix-command flakes",
            "build",
            "--no-update-lock-file",
            "--no-write-lock-file",
            "--out-link",
            link,
            f"git+{REPO.as_uri()}?rev={revision}#{APP}",
        ],
        check=True,
        stdout=sys.stderr,
    )
    return link.resolve(strict=True)


def build():
    require(
        os.uname().nodename == "aso" and not SIGNER.is_socket(),
        "Run build from the trusted operator session on aso",
    )
    revision = git("rev-parse", "HEAD")
    require(
        not git("status", "--porcelain", "--untracked-files=no"),
        "Commit tracked changes first",
    )
    target = STAGING / revision
    require(not os.path.lexists(target), f"Already prepared: {target}")
    STAGING.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".prepare-", dir=STAGING) as work:
        work = Path(work)
        output = nix_build(revision, work / "result")
        tree = work / "tree"
        (tree / "bin").mkdir(parents=True)
        shutil.copyfile(output / BINARY, tree / BINARY)
        for path in (tree, tree / "bin", tree / BINARY):
            path.chmod(0o755)
        verify_layout(tree)
        digest = manifest_digest(tree, revision, local=True)
        tree.rename(target)
    print(revision, digest)


def verify_release(revision, digest):
    tree = RELEASES / revision
    verify_layout(tree)
    require(os.statvfs(tree).f_flag & os.ST_RDONLY, f"Expected read-only mount: {tree}")
    require(manifest_digest(tree, revision) == digest, "Manifest digest mismatch")
    return tree


def check_submission(ok, action):
    require(
        ok,
        f"{action} not confirmed. Check the Release Manager job history before any retry.",
    )


def report_poll_id(result):
    # The client writes this error context if polling fails after submission.
    if result.returncode != 0:
        line, _, _ = result.stderr.partition(b"\n")
        match = re.fullmatch(rb"Error: poll job (" + JOB_ID.encode() + rb")\r?", line)
        if match:
            print(match[1].decode(), flush=True)


def publish(revision, digest):
    tree = verify_release(revision, digest)
    result = client("publish", HOST, APP, tree, revision, *META, expected=digest)
    report_poll_id(result)
    check_submission(
        result.returncode == 0 and result.stdout.strip() == digest.encode(), "publish"
    )
    print(digest)


def job(action, digest=None):
    args = ["run", f"action=app.{action}", f"hostId={HOST}", f"appId={APP}"]
    if digest is not None:
        args.append(f"releaseDigest={digest}")
    result = client(*args)
    try:
        report = json.loads(result.stdout)
    except ValueError:
        report = None
    job_id = report.get("id") if isinstance(report, dict) else None
    has_id = isinstance(job_id, str) and re.fullmatch(JOB_ID, job_id)
    if has_id:
        print(job_id, flush=True)
    else:
        report_poll_id(result)
    check_submission(
        has_id and result.returncode == 0 and report.get("state") == "succeeded", action
    )
    return report.get("output")


def status(expected=None):
    report = job("status")
    status = report.get("output") if isinstance(report, dict) else None
    require(
        isinstance(status, dict), "Missing application status in Release Manager job"
    )
    running = status.get("running")
    require(
        is_digest(running)
        and running == status.get("installed")
        and status.get("health") == "healthy",
        "No installed release is confirmed running and healthy",
    )
    require(
        expected is None or expected == running,
        "The healthy release digest does not match",
    )
    print(running)


def select(action, digest):
    job(action, digest)
    status(digest)


def main(args):
    match args:
        case ["build"]:
            build()
        case ["status"]:
            status()
        case ["publish", revision, digest] if re.fullmatch(
            r"[0-9a-f]{40}", revision
        ) and is_digest(digest):
            publish(revision, digest)
        case ["stage", digest] if is_digest(digest):
            job("stage", digest)
            print(digest)
        case [("activate" | "rollback") as action, digest] if is_digest(digest):
            select(action, digest)
        case _:
            sys.exit(
                "Usage: deploy.sh build | publish REV DIGEST"
                " | {stage|activate|rollback} DIGEST | status"
            )


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
