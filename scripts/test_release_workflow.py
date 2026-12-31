"""Run the publication gates and candidate selection offline, using the workflow's Bash."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
RELEASE = yaml.load((WORKFLOWS / "release.yml").read_text(), Loader=yaml.BaseLoader)
JOBS = RELEASE["jobs"]


def step(job, **match):
    return next(s for s in JOBS[job]["steps"] if match.items() <= s.items())


class ReleaseWorkflowTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def shell(self, script, *, success=True, **env):
        output = self.root / "output"
        output.write_text("")
        result = subprocess.run(
            ["bash", "-c", script], cwd=self.root, text=True, capture_output=True,
            env={"PATH": "/usr/bin:/bin", "GITHUB_OUTPUT": str(output), "GITHUB_ENV": str(output),
                 "GITHUB_REPOSITORY": "example/linlang", **env},
        )
        self.assertEqual(result.returncode == 0, success, result.stderr + result.stdout)
        return dict(line.split("=", 1) for line in output.read_text().splitlines())

    def test_only_ci_verified_releases_and_rebuilds_can_publish(self):
        self.assertEqual(RELEASE["on"]["push"]["branches"], ["main"])
        self.assertEqual(JOBS["prepare"]["if"], "github.event_name == 'push' && github.ref == 'refs/heads/main'")
        self.assertEqual(JOBS["prepare"]["strategy"], JOBS["build"]["strategy"])
        writers = {key for key, job in JOBS.items() if job.get("permissions", {}).get("packages") == "write"}
        self.assertEqual(writers, {"build", "manifest"})
        for key in writers:
            self.assertIn("verify", JOBS[key]["needs"])
            self.assertEqual(JOBS[key]["if"], "github.event_name != 'push'")
        # Read-only preparation runs in parallel with CI verification after source resolution.
        for key in ("resolve_ffmpeg", "web_ui", "fonts"):
            self.assertEqual(JOBS[key]["needs"], "resolve_source")
            self.assertNotIn("packages", JOBS[key].get("permissions", {}))
        candidate = step("verify", id="candidate")
        self.assertEqual(candidate["if"], "github.event_name == 'release'")
        for condition in ("event=push", "branch=main", "head_sha=$SOURCE_SHA"):
            self.assertIn(condition, candidate["run"])
        self.assertFalse(any("actions/cache/save@" in s.get("uses", "") for s in JOBS["build"]["steps"]))

    def test_release_joins_preparation_and_only_uses_successful_run(self):
        script = """
        gh() {
          case "$1 $2" in
            "api "*/workflows/release.yml/runs*) echo "$RUN_ID" ;;
            "run watch") [[ -n "$RUN_ID" && "$3" == "$RUN_ID" ]] && touch watched ;;
            "api "*/actions/runs/"$RUN_ID") test -f watched && echo "$RESULT" ;;
            *) return 1 ;;
          esac
        }
        """ + step("verify", id="candidate")["run"]
        for run, result in [("", ""), ("123", "success"), ("124", "failure"), ("125", "cancelled")]:
            with self.subTest(result=result):
                (self.root / "watched").unlink(missing_ok=True)
                outputs = self.shell(script, RUN_ID=run, RESULT=result, SOURCE_SHA="a" * 40)
                self.assertEqual(outputs, {"run": run} if result == "success" else {})

    def test_main_and_tag_agree_on_release_identity_and_reject_moved_tag(self):
        script = 'git() { echo "$HEAD_SHA"; }\n' + step("resolve_source", id="source")["run"]
        (self.root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.0.1"\n')
        (self.root / "rust-toolchain.toml").write_text('[toolchain]\nchannel = "1.101.0"\n')
        (self.root / "docker").mkdir()
        (self.root / "docker/Dockerfile.builder").write_text("FROM rust:1.101.0-slim-trixie\n")
        env = dict(HEAD_SHA="a" * 40, GITHUB_SHA="a" * 40, RELEASE_TAG="v1.0.1")
        candidate = self.shell(script, GITHUB_EVENT_NAME="push", **{**env, "RELEASE_TAG": ""})
        self.assertEqual(candidate["sha"], env["HEAD_SHA"])
        self.assertEqual(candidate["version"], env["RELEASE_TAG"])
        self.assertEqual(candidate["rust_version"], "1.101.0")
        self.assertRegex(candidate["builder_recipe"], r"^[0-9a-f]{16}$")
        self.assertEqual(candidate, self.shell(script, GITHUB_EVENT_NAME="release", **env))
        self.shell(script, success=False, GITHUB_EVENT_NAME="release", **{**env, "HEAD_SHA": "b" * 40})

    def test_each_required_ci_job_can_block_the_release(self):
        ci = yaml.load((WORKFLOWS / "ci.yml").read_text(), Loader=yaml.BaseLoader)
        required = ["verify", "verify_no_ffmpeg", "admin_ui", "pg19-integration", "container_graph"]
        self.assertEqual(JOBS["verify"]["if"], "github.event_name != 'push'")
        gate = step("verify", name="Require successful CI verification for the release commit")
        script = 'gh() { jq -r "${!#}" <<< "$CHECKS"; }\nsleep() { exit 1; }\n' + gate["run"]
        for failed in [None, *required]:
            with self.subTest(failed=failed):
                checks = [{"name": ci["jobs"][key]["name"], "status": "completed",
                           "conclusion": "failure" if key == failed else "success"} for key in required]
                self.shell(script, success=failed is None, CHECKS=json.dumps({"check_runs": checks}),
                           SOURCE_SHA="a" * 40, RELEASE_TAG="v1.0.0")

    def test_binary_inputs_and_dependency_cache_have_different_lifetimes(self):
        inputs = step("prepare", id="inputs")
        self.assertEqual(inputs, step("build", id="inputs"))
        sdk = "ghcr.io/example/linlang@sha256:"
        base = dict(ARCH="amd64", SOURCE_SHA="a" * 40, VERSION="v1.0.0", RUST_VERSION="1.101.0",
                    TRAKT="client-a", DUCKLOG="client-b", FFMPEG_PAYLOAD_IMAGE=sdk + "1" * 64)
        lock = self.root / "Cargo.lock"
        lock.write_text('[[package]]\nname="linlang-server"\nversion="1.0.0"\n'
                        '[[package]]\nname="tokio"\nversion="1.2.3"\nsource="registry+example"\n')
        original = self.shell(inputs["run"], **base)
        self.assertEqual(original["workspace"], "linlang-server")
        self.assertEqual(original["fallback_prefix"], "release-rust-1.101.0-trixie-amd64-")
        for key, value in dict(ARCH="arm64", SOURCE_SHA="b" * 40, VERSION="v1.0.1", RUST_VERSION="1.102.0",
                               TRAKT="", DUCKLOG="client-c", FFMPEG_PAYLOAD_IMAGE=sdk + "2" * 64).items():
            with self.subTest(key=key):
                changed = self.shell(inputs["run"], **{**base, key: value})
                self.assertNotEqual(original["artifact"], changed["artifact"])
                self.assertEqual(
                    original["prefix"] != changed["prefix"],
                    key in ("ARCH", "RUST_VERSION", "FFMPEG_PAYLOAD_IMAGE"),
                )
                self.assertEqual(
                    original["fallback_prefix"] != changed["fallback_prefix"],
                    key in ("ARCH", "RUST_VERSION"),
                )
        restore = step("build", id="rust")
        self.assertIn("steps.inputs.outputs.prefix", restore["with"]["restore-keys"])
        self.assertIn("steps.inputs.outputs.fallback_prefix", restore["with"]["restore-keys"])
        lock.write_text(lock.read_text().replace("1.0.0", "1.0.1"))
        self.assertEqual(original["deps"], self.shell(inputs["run"], **base)["deps"])
        lock.write_text(lock.read_text().replace("1.2.3", "1.2.4"))
        self.assertNotEqual(original["deps"], self.shell(inputs["run"], **base)["deps"])

    def test_absent_sdk_skips_preparation_only(self):
        script = step("prepare", id="inputs")["run"]
        self.assertEqual(self.shell(script, GITHUB_EVENT_NAME="push"), {})
        self.shell(script, GITHUB_EVENT_NAME="release", success=False)

    def test_only_the_requested_unexpired_artifact_skips_compilation(self):
        probe = step("build", name="Check candidate availability")
        script = 'gh() { echo "$ARTIFACTS"; }\n' + probe["run"]
        target = {"name": "server-arm64-123", "expired": False}
        other = {"name": "server-amd64-123", "expired": False}
        for artifacts, hit in [([], False), ([other], False), ([dict(target, expired=True)], False),
                               ([target, other], True)]:
            with self.subTest(artifacts=artifacts):
                result = self.shell(script, ARTIFACTS=json.dumps({"artifacts": artifacts}),
                                    RUN_ID="123", NAME=target["name"])
                self.assertEqual(result.get("PREBUILT_SERVER") == "true", hit)
        self.shell(script, success=False, ARTIFACTS=json.dumps({"artifacts": [target, target]}),
                   RUN_ID="123", NAME=target["name"])
        compile_step = step("build", name="Build linlang-server in Debian Trixie toolchain")
        self.assertIn("env.PREBUILT_SERVER != 'true'", compile_step["if"])

    def test_reusable_rust_builder_selection_and_fallback(self):
        selector = step("prepare", id="builder")
        self.assertEqual(selector, step("build", id="builder"))
        script = r"""
        docker() {
          case "$1 $2" in
            "pull --platform") [[ "$PULL_OK" == true ]] ;;
            "image inspect")
              if [[ "$4" == *"RepoDigests"* ]]; then
                echo "ghcr.io/example/linlang@sha256:1111111111111111111111111111111111111111111111111111111111111111"
              else
                echo "$LABELS"
              fi ;;
            *) return 1 ;;
          esac
        }
        """ + selector["run"]
        base = dict(REGISTRY="ghcr.io", IMAGE_NAME="example/linlang", ARCH="amd64",
                    PLATFORM="linux/amd64", RUST_VERSION="1.101.0", BUILDER_RECIPE="0123456789abcdef")
        hit = self.shell(script, PULL_OK="true", LABELS="1.101.0:0123456789abcdef", **base)
        self.assertEqual(hit["needs_build"], "false")
        self.assertEqual(hit["RUST_BUILDER_PREBUILT"], "true")
        miss = self.shell(script, PULL_OK="false", LABELS="", **base)
        self.assertEqual(miss["needs_build"], "true")
        self.assertEqual(miss["RUST_BUILDER_PREBUILT"], "false")
        self.assertEqual(miss["RUST_BUILDER_IMAGE"], "rust:1.101.0-slim-trixie")
        stale = self.shell(script, PULL_OK="true", LABELS="1.100.0:0123456789abcdef", **base)
        self.assertEqual(stale["needs_build"], "true")
        self.assertEqual(stale["RUST_BUILDER_PREBUILT"], "false")

    def test_image_gate_rejects_wrong_binary_version_and_broken_linkage(self):
        verify = step("build", name="Verify published release artifacts")["run"]
        # Run the actual image checks with an isolated filesystem and fake
        # Docker responses, including the runtime's /bin/sh -e semantics.
        script = r"""
        mkdir -p docker fonts linlang-ctx/bin
        echo font > fonts/test.ttf
        (cd fonts && sha256sum test.ttf) > docker/fonts.sha256
        echo server > linlang-ctx/bin/linlang-server
        file() { echo "ELF 64-bit, stripped"; }
        readelf() {
          [[ "$FAULT" != readelf ]] || return 1
          echo "Shared library: [libavcodec.so]"
        }
        docker() {
          case "$1 ${2:-}" in
            "pull "*|"rm "*) return 0 ;;
            "create "*) echo image ;;
            "image inspect") echo 123456 ;;
            "cp image:/app/linlang-server") echo "${BINARY:-server}" > "$3" ;;
            "cp image:/app/fonts") cp -r fonts "$3" ;;
            "run --rm")
              if [[ "$4" == /bin/sh ]]; then
                [[ "$7" == *"LICENSE"* ]] && return 0
                /bin/sh -ec '
                  ldd() {
                    case "$FAULT:$1" in
                      ldd:/app/linlang-server) return 1 ;;
                      missing:/opt/ffmpeg/bin/ffprobe) echo "libavformat.so => not found" ;;
                      *) echo "libavformat.so => /opt/ffmpeg/lib/libavformat.so" ;;
                    esac
                  }
                  ffmpeg() {
                    echo " scale subtitles tonemap zscale libplacebo libaom-av1 libx264 libx265 libvpx-vp9 libopus https"
                  }
                '"$7"
              else
                echo "${4##*/} version ${VERSION:-9.1} Copyright"
              fi ;;
            *) return 1 ;;
          esac
        }
        """ + verify.replace("/usr/bin/ffmpeg", "./forbidden").replace(
            "/usr/local/bin/ffmpeg -hide", "ffmpeg -hide"
        )
        env = dict(PUBLISHED_IMAGE="image", RUNNER_TEMP=str(self.root), EXPECTED_FFMPEG_VERSION="9.1")
        self.shell(script, FAULT="", **env)
        for fault in ["ldd", "missing", "readelf"]:
            with self.subTest(fault=fault):
                self.shell(script, success=False, FAULT=fault, **env)
        self.shell(script, success=False, FAULT="", VERSION="9.1.1", **env)
        self.shell(script, success=False, FAULT="", BINARY="stale", **env)

    def test_manifest_uses_both_verified_digests_and_rejects_partial_results(self):
        env = dict(RUNNER_TEMP=str(self.root), REGISTRY="ghcr.io", IMAGE_NAME="example/linlang",
                   PACKAGE_DESCRIPTION="Linlang", TAGS="ghcr.io/example/linlang:0.1.2")
        digests = self.root / "digests"
        digests.mkdir()
        record = step("build", name="Record verified platform digest")["run"]
        publish = ('docker() { printf "%s\\n" "$@" > args; }\n'
                   + step("manifest", name="Create multi-platform manifests")["run"])
        expected = []
        for arch, char in [("amd64", "a"), ("arm64", "b")]:
            self.shell(publish, success=False, **env)
            self.assertFalse((self.root / "args").exists())
            digest = "sha256:" + char * 64
            self.shell(record, ARCH=arch, DIGEST=digest, **env)
            path = self.root / f"{arch}.digest"
            path.rename(digests / path.name)
            expected.append(f"ghcr.io/example/linlang@{digest}")
        self.shell(publish, **env)
        args = (self.root / "args").read_text().splitlines()
        self.assertEqual(args[-4:], ["--tag", env["TAGS"], *expected])


if __name__ == "__main__":
    unittest.main()
