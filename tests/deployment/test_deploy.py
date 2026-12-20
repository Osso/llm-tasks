import contextlib
import hashlib
import importlib.machinery
import importlib.util
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
LOADER = importlib.machinery.SourceFileLoader("deploy", str(ROOT / "deploy.sh"))
SPEC = importlib.util.spec_from_loader(LOADER.name, LOADER)
deploy = importlib.util.module_from_spec(SPEC)
LOADER.exec_module(deploy)

REV = "12" * 20
MANIFEST = b'{"manifest":"test fixture"}'
DIGEST = "sha256:" + hashlib.sha256(MANIFEST).hexdigest()
OTHER = "sha256:" + "f" * 64
MANAGED = ["/opt/release-manager/bin/release-manager", "client"]
RM_ENV = {
    "RM_URL": "https://releases.localdomain:9443",
    "SSL_CERT_FILE": "/etc/release-manager/nas-ca.pem",
}
PRIVATE = b"not-for-operator-output"


def result(stdout=b"", *, stderr=PRIVATE, code=0):
    return subprocess.CompletedProcess([], code, stdout, stderr)


def job(job_id, *, output=None, state="succeeded", code=0):
    report = {"id": job_id, "state": state, "output": output}
    return result(json.dumps(report).encode(), code=code)


def health(*, installed=DIGEST, running=DIGEST, state="healthy"):
    return {"output": {"installed": installed, "running": running, "health": state}}


def make_tree(root):
    binary = root / "bin/lt"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"lt fixture")
    for path in (root, binary.parent, binary):
        path.chmod(0o755)
    return root


class DeployTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.staging = self.work / "shared/llm-tasks"
        self.releases = self.work / "managed/releases"
        self.run_client = self.enterContext(mock.patch.object(deploy.subprocess, "run"))
        self.enterContext(mock.patch.object(deploy, "STAGING", self.staging))
        self.enterContext(mock.patch.object(deploy, "RELEASES", self.releases))
        self.enterContext(mock.patch.object(deploy, "SIGNER", self.work / "absent"))
        self.enterContext(
            mock.patch.object(
                deploy.os, "uname", return_value=SimpleNamespace(nodename="aso")
            )
        )
        self.stdout = io.StringIO()
        self.enterContext(contextlib.redirect_stdout(self.stdout))

    def run_call(self, action, digest=None):
        args = [f"action=app.{action}", "hostId=sakuin", "appId=llm-tasks"]
        if digest is not None:
            args.append(f"releaseDigest={digest}")
        return mock.call([*MANAGED, "run", *args], env=RM_ENV, capture_output=True)

    def manifest_call(self, tree):
        return mock.call(
            [*MANAGED, "manifest", tree, REV, "1", "llm-tasks service"],
            env=RM_ENV,
            capture_output=True,
        )

    def test_build_copies_only_executable_from_locked_head_and_keeps_trees(self):
        source = make_tree(self.work / "store")
        (source / "not-in-release").touch()
        (source / "bin/lt").chmod(0o555)
        existing = make_tree(self.staging / ("ab" * 20))
        target = self.staging / REV
        git = self.enterContext(
            mock.patch.object(deploy, "git", side_effect=[REV, "", REV, ""])
        )

        def build_and_manifest(argv, **kwargs):
            if argv[0] == "nix":
                self.assertEqual(argv[-1], f"git+{ROOT.as_uri()}?rev={REV}#llm-tasks")
                self.assertIn("--no-update-lock-file", argv)
                self.assertIn("--no-write-lock-file", argv)
                argv[argv.index("--out-link") + 1].symlink_to(source)
                return result()
            tool, group, command, tree, revision, version, changes = argv
            self.assertEqual(
                (tool, group, command), ("release-manager", "client", "manifest")
            )
            self.assertEqual(
                (revision, version, changes), (REV, "1", "llm-tasks service")
            )
            self.assertNotIn("env", kwargs)
            self.assertFalse(target.exists())
            self.assertEqual(
                {p.relative_to(tree).as_posix() for p in tree.rglob("*")},
                {"bin", "bin/lt"},
            )
            for path in (tree, tree / "bin", tree / "bin/lt"):
                self.assertEqual(path.stat().st_mode & 0o777, 0o755)
            return result(MANIFEST)

        self.run_client.side_effect = build_and_manifest
        deploy.main(["build"])
        self.assertEqual(self.stdout.getvalue(), f"{REV} {DIGEST}\n")
        self.assertEqual((target / "bin/lt").read_bytes(), b"lt fixture")
        self.assertEqual(set(self.staging.iterdir()), {existing, target})
        with self.assertRaisesRegex(SystemExit, "Already prepared"):
            deploy.main(["build"])
        self.assertEqual(self.run_client.call_count, 2)
        self.assertEqual(
            git.call_args_list[:2],
            [
                mock.call("rev-parse", "HEAD"),
                mock.call("status", "--porcelain", "--untracked-files=no"),
            ],
        )

    def test_build_refuses_dirty_tracked_files_before_running_tools(self):
        with mock.patch.object(deploy, "git", side_effect=[REV, " M Cargo.toml"]):
            with self.assertRaisesRegex(SystemExit, "Commit tracked changes first"):
                deploy.main(["build"])
        self.run_client.assert_not_called()
        self.assertFalse(self.staging.exists())

    def publish_fixture(self):
        tree = make_tree(self.releases / REV)
        self.enterContext(
            mock.patch.object(
                deploy.os, "statvfs", return_value=SimpleNamespace(f_flag=os.ST_RDONLY)
            )
        )
        return tree

    def test_publish_verifies_manifest_and_pins_managed_client_environment(self):
        tree = self.publish_fixture()
        self.run_client.side_effect = [
            result(MANIFEST),
            result((DIGEST + "\n").encode()),
        ]
        with mock.patch.dict(
            os.environ,
            {"RM_URL": "attacker", "SSL_CERT_FILE": "attacker", "PATH": str(self.work)},
        ):
            deploy.main(["publish", REV, DIGEST])
        self.assertEqual(self.stdout.getvalue(), f"{DIGEST}\n")
        self.assertEqual(
            self.run_client.call_args_list,
            [
                self.manifest_call(tree),
                mock.call(
                    [
                        *MANAGED,
                        "publish",
                        "sakuin",
                        "llm-tasks",
                        tree,
                        REV,
                        "1",
                        "llm-tasks service",
                    ],
                    env={**RM_ENV, "RM_EXPECT_DIGEST": DIGEST},
                    capture_output=True,
                ),
            ],
        )

    def test_publish_refuses_a_writable_bind_before_running_client(self):
        tree = make_tree(self.releases / REV)
        with mock.patch.object(
            deploy.os, "statvfs", return_value=SimpleNamespace(f_flag=0)
        ) as fs:
            with self.assertRaisesRegex(SystemExit, "Expected read-only mount"):
                deploy.main(["publish", REV, DIGEST])
        fs.assert_called_once_with(tree)
        self.run_client.assert_not_called()

    def test_publish_rejects_symlink_or_extra_file_before_running_client(self):
        tree = self.publish_fixture()
        extra = tree / "bin/unexpected"
        extra.touch()
        with self.assertRaisesRegex(SystemExit, "Expected only bin/lt"):
            deploy.main(["publish", REV, DIGEST])
        extra.unlink()
        binary = tree / "bin/lt"
        binary.rename(self.work / "external")
        binary.symlink_to(self.work / "external")
        with self.assertRaisesRegex(SystemExit, "Expected 0755"):
            deploy.main(["publish", REV, DIGEST])
        self.run_client.assert_not_called()

    def test_publish_stops_at_manifest_mismatch(self):
        tree = self.publish_fixture()
        self.run_client.return_value = result(MANIFEST)
        with self.assertRaisesRegex(SystemExit, "Manifest digest mismatch"):
            deploy.main(["publish", REV, OTHER])
        self.assertEqual(self.run_client.call_args_list, [self.manifest_call(tree)])

    def test_publish_poll_failure_reports_only_job_id_and_does_not_retry(self):
        tree = self.publish_fixture()
        self.run_client.side_effect = [
            result(MANIFEST),
            result(
                PRIVATE,
                stderr=b"Error: poll job job-12\n\nCaused by:\n    " + PRIVATE,
                code=1,
            ),
        ]
        with self.assertRaisesRegex(SystemExit, "publish not confirmed") as error:
            deploy.main(["publish", REV, DIGEST])
        self.assertNotIn(PRIVATE.decode(), str(error.exception))
        self.assertEqual(self.stdout.getvalue(), "job-12\n")
        self.assertEqual(self.run_client.call_count, 2)
        self.assertEqual(self.run_client.call_args_list[0], self.manifest_call(tree))

    def test_stage_submits_only_stage_for_digest(self):
        self.run_client.return_value = job("job-stage", output=PRIVATE.decode())
        deploy.main(["stage", DIGEST])
        self.assertEqual(
            self.run_client.call_args_list, [self.run_call("stage", DIGEST)]
        )
        self.assertEqual(self.stdout.getvalue(), f"job-stage\n{DIGEST}\n")

    def test_select_confirms_healthy_requested_release(self):
        for action in ("activate", "rollback"):
            with self.subTest(action=action):
                self.run_client.reset_mock()
                self.stdout.seek(0)
                self.stdout.truncate()
                self.run_client.side_effect = [
                    job("job-select"),
                    job("job-status", output=health()),
                ]
                deploy.main([action, DIGEST])
                self.assertEqual(
                    self.run_client.call_args_list,
                    [self.run_call(action, DIGEST), self.run_call("status")],
                )
                self.assertEqual(
                    self.stdout.getvalue(), f"job-select\njob-status\n{DIGEST}\n"
                )

    def test_select_does_not_request_status_after_failure(self):
        for response, expected_id in (
            (
                job("job-failed", state="failed", code=1, output=PRIVATE.decode()),
                "job-failed\n",
            ),
            (
                result(
                    PRIVATE,
                    stderr=b"Error: poll job job-poll\n\nCaused by:\n    " + PRIVATE,
                    code=1,
                ),
                "job-poll\n",
            ),
            (
                result(
                    PRIVATE, stderr=PRIVATE + b"\nError: poll job not-a-context", code=1
                ),
                "",
            ),
        ):
            with self.subTest(expected_id=expected_id):
                self.run_client.reset_mock()
                self.stdout.seek(0)
                self.stdout.truncate()
                self.run_client.return_value = response
                with self.assertRaisesRegex(
                    SystemExit, "activate not confirmed"
                ) as error:
                    deploy.main(["activate", DIGEST])
                self.assertNotIn(PRIVATE.decode(), str(error.exception))
                self.assertEqual(
                    self.run_client.call_args_list, [self.run_call("activate", DIGEST)]
                )
                self.assertEqual(self.stdout.getvalue(), expected_id)

    def test_status_rejects_unhealthy_or_inconsistent_releases(self):
        for report in (health(state="unhealthy"), health(installed=OTHER)):
            with self.subTest(report=report):
                self.run_client.reset_mock()
                self.stdout.seek(0)
                self.stdout.truncate()
                self.run_client.return_value = job("job-status", output=report)
                with self.assertRaisesRegex(
                    SystemExit, "No installed release is confirmed"
                ):
                    deploy.main(["status"])
                self.assertEqual(
                    self.run_client.call_args_list, [self.run_call("status")]
                )
                self.assertEqual(self.stdout.getvalue(), "job-status\n")

    def test_rollback_rejects_a_different_healthy_release(self):
        self.run_client.side_effect = [
            job("job-rollback"),
            job("job-status", output=health(installed=OTHER, running=OTHER)),
        ]
        with self.assertRaisesRegex(
            SystemExit, "The healthy release digest does not match"
        ):
            deploy.main(["rollback", DIGEST])
        self.assertEqual(
            self.run_client.call_args_list,
            [self.run_call("rollback", DIGEST), self.run_call("status")],
        )
        self.assertEqual(self.stdout.getvalue(), "job-rollback\njob-status\n")

    def test_invalid_cli_forms_do_not_run_external_commands(self):
        for args in (
            [],
            ["purge"],
            ["deploy", DIGEST],
            ["publish", "../x", DIGEST],
            ["stage", "latest"],
            ["status", DIGEST],
        ):
            with self.subTest(args=args):
                with self.assertRaisesRegex(SystemExit, "Usage: deploy.sh"):
                    deploy.main(args)
        self.run_client.assert_not_called()
