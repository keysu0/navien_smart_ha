"""Prepare a reproducible Navien release. Only the read-only job runs candidate code."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from zipfile import ZipFile, ZipInfo, ZIP_STORED

UPSTREAM = "ripe-avocado/navien_smart_ha"
FORK = "keysu0/navien_smart_ha"
INITIAL = "5b21e10a7ebb0ce51efa2dc9115b219cb717d4f5"
BRANCH = "nrm35-stable"
ROOT = "custom_components/navien_smarthome/"
MANIFEST = ROOT + "manifest.json"
PACKAGE = "navien_smarthome.zip"


def run(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def git(*args):
    return run("git", *args)


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def api(path):
    return json.loads(run("gh", "api", path))


def output(**values):
    for key, value in values.items():
        check(re.fullmatch(r"[a-zA-Z0-9.]+", value), "Invalid output")
        print(f"{key}={value}", flush=True)
        if os.getenv("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a") as f:
                print(f"{key}={value}", file=f)


def release_number(tag):
    check(re.fullmatch(r"v\d+\.\d+\.\d+", tag), f"Unsupported upstream tag {tag!r}")
    return tuple(map(int, tag[1:].split(".")))


def prepare(current, upstream, tag):
    version = tag[1:] + ".post1"
    release_number(tag)
    old = json.loads(git("show", f"{current}:{MANIFEST}"))
    new = json.loads(git("show", f"{upstream}:{MANIFEST}"))
    check(new["domain"] == old["domain"] == "navien_smarthome" and new["version"] == tag[1:],
          "Manifest and stable release do not match")
    check(re.fullmatch(r"\d+\.\d+\.\d+\.post\d+", old["version"]), "Unexpected fork version")
    previous = old["version"].split(".post")[0]
    base = git("merge-base", current, upstream)
    original = json.loads(git("show", f"{base}:{MANIFEST}"))
    check(original["version"] == previous and dict(old, version=previous) == original,
          "Diverged history or local manifest edits. Review before merging.")
    check(release_number("v" + previous) <= release_number(tag), "Refusing downgrade")
    check(not git("diff", "--name-only", base, upstream, "--", ".github/workflows", ".gitmodules",
                  ".gitattributes", "tests/run.py", "tests/test_nrm35_control.py", "tests/test_nrm35_wire.py"),
          "CI or test harness changed upstream. Manual review required.")
    if previous == tag[1:]:
        check(base == upstream, "Retagged release")
        return current, old["version"]
    # Drop only the local version suffix before merging to avoid a conflict at every release.
    git("read-tree", current)
    git("restore", "--source", base, "--staged", "--", MANIFEST)
    neutral = git("commit-tree", git("write-tree"), "-p", current, "-m", "Normalize release version")
    merge = subprocess.run(["git", "merge-tree", "--write-tree", neutral, upstream],
                           text=True, stdout=subprocess.PIPE, check=False)
    if merge.returncode:
        print(merge.stdout[:4000])
        raise RuntimeError("Merge conflict. No release published.")
    git("read-tree", merge.stdout.strip())
    check(json.loads(git("show", ":" + MANIFEST)) == new, "Unexpected manifest merge")
    new["version"] = version
    blob = run("git", "hash-object", "-w", "--stdin", input=json.dumps(new, indent=2, ensure_ascii=False)+"\n")
    git("update-index", "--cacheinfo", "100644", blob, MANIFEST)
    commit = git("commit-tree", git("write-tree"), "-p", current, "-p", upstream,
                 "-m", f"Merge {tag} with NRM-35D controls ({version})")
    return commit, version


def package(commit, destination):
    files = git("ls-tree", "-r", commit).splitlines()
    with ZipFile(destination, "w") as z:
        for line in files:
            meta, path = line.split("\t", 1)
            mode, kind, sha = meta.split()
            check(kind == "blob" and mode in ("100644", "100755"), "Unsupported file type")
            if not path.startswith(ROOT):
                continue
            rel = path[len(ROOT):]
            check(re.fullmatch(r"[a-zA-Z0-9_@./-]+", rel) and ".." not in rel and
                  rel.endswith((".py", ".json", ".yaml", ".png", ".svg", ".webp")), "Review new files")
            data = subprocess.check_output(["git", "cat-file", "blob", sha])
            if rel.endswith(".json"):
                json.loads(data)
            if rel.endswith(".py"):
                compile(data, rel, "exec")
            info = ZipInfo(rel, (2026, 1, 1, 0, 0, 0))
            info.external_attr = 0o100644 << 16
            z.writestr(info, data, compress_type=ZIP_STORED)
    with ZipFile(destination) as z:
        check({"manifest.json", "__init__.py", "climate.py", "select.py", "nrm35.py",
               "sensor.py", "translations/ko.json"} <= set(z.namelist()) and z.testzip() is None,
              "Invalid release archive")
    return hashlib.sha256(destination.read_bytes()).hexdigest()


def fix_polling_fixture(tmp):
    """Give the simulated last message a positive timestamp on freshly booted runners."""
    path = Path(tmp, "tests/test_boiler_beta.py")
    source = path.read_text(encoding="utf-8")
    start = "now = coord_mod.time.monotonic()\nquiet.boilers[ID_20].last_message_at"
    end = 'r.section("제어 — 설정과 기종")'
    if start not in source:
        return  # The upstream test no longer uses this fixture.
    check(source.count(start) == source.count(end) == 1 and source.index(start) < source.index(end),
          "Review changed boiler polling fixture")
    # Change only the coordinator's clock for this test block in the disposable
    # worktree. Leave every assertion, elapsed interval and production file intact.
    source = source.replace(start, "_original_time = coord_mod.time\n"
                            "coord_mod.time = SimpleNamespace(monotonic=lambda: 3600.0)\n" + start)
    path.write_text(source.replace(end, "coord_mod.time = _original_time\n" + end), encoding="utf-8")
    print("Using a deterministic clock for the boiler polling fixture")


def tests(commit):
    with tempfile.TemporaryDirectory() as tmp:
        git("worktree", "add", "--quiet", "--detach", tmp, commit)
        fix_polling_fixture(tmp)
        env = {"PATH": os.environ["PATH"], "HOME": tmp, "LANG": "C.UTF-8", "PYTHONUTF8":"1"}
        result = subprocess.run([sys.executable, "tests/run.py"], cwd=tmp, env=env,
                                capture_output=True, text=True, timeout=300)
        print(result.stdout[-1700:], result.stderr[-1300:])
        if result.returncode:
            print("\n".join(line for line in result.stdout.splitlines() if "✗" in line)[:2400])
        match = re.search(r"합계: (\d+) 통과 / 0 실패", result.stdout)
        check(result.returncode == 0 and match and int(match[1]) >= 618 and
              all(name in result.stdout for name in ("test_nrm35_control.py", "test_nrm35_wire.py",
                                                       "test_boiler_nrm35_control.py", "test_no_real_ids.py")),
              "Test regression or missing coverage")
        git("worktree", "remove", "--force", tmp)


def main(publish):
    check(os.environ["GITHUB_REPOSITORY"] == FORK, "Wrong repository")
    latest = api(f"repos/{UPSTREAM}/releases/latest")
    tag = latest["tag_name"]
    release_number(tag)
    check(not latest["draft"] and not latest["prerelease"], "Not a stable version")
    git("fetch", "--quiet", "--no-tags", f"https://github.com/{UPSTREAM}.git", f"refs/tags/{tag}")
    upstream = git("rev-parse", "FETCH_HEAD^{commit}")
    ref = f"refs/remotes/origin/{BRANCH}"
    current = git("rev-parse", ref) if git("branch", "-r", "--list", "origin/" + BRANCH) else INITIAL
    candidate, version = prepare(current, upstream, tag)
    release = "v" + version
    tree = git("rev-parse", candidate + "^{tree}")
    previous = api(f"repos/{FORK}/releases?per_page=100")
    existing = next((r for r in previous if r["tag_name"] == release), None)
    dest = Path(os.environ["RUNNER_TEMP"]) / PACKAGE
    digest = package(candidate, dest)
    if existing and not existing["draft"]:
        check(not existing["prerelease"] and any(a["name"] == PACKAGE and a.get("digest") ==
              "sha256:" + digest for a in existing["assets"]), "Published archive differs")
        check(git("rev-parse", f"refs/tags/{release}^{{commit}}") == candidate, "Published tag differs")
        if not publish and os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch":
            tests(candidate)
        print("Already published", release)
        output(ready="no")
        return
    check(existing is None, "Review existing draft before retrying")
    if not publish:
        tests(candidate)
        output(ready="yes", tree=tree, digest=digest, upstream=upstream, version=version)
        return
    # Recreate the tested tree in a fresh job. Never execute merged files with a write token.
    for key, value in dict(TREE=tree, DIGEST=digest, UPSTREAM=upstream, VERSION=version).items():
        check(os.environ["CHECKED_" + key] == value, "Candidate changed since test")
    tag_ref = "refs/tags/" + release
    if git("tag", "--list", release):
        check(git("rev-parse", tag_ref + "^{commit}") == candidate, "Refusing to replace tag")
    git("-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
        "push", "--atomic", "origin", candidate + ":refs/heads/" + BRANCH, candidate + ":" + tag_ref)
    notes = (f"Original release: https://github.com/{UPSTREAM}/releases/tag/{tag}\n\n"
             "NRM-35D 각방 확장 제어 · 반복예약 · 60초 명령 대기열 · 진단 기록.\n\n"
             "모의 테스트 통과. 설치 전 백업 및 설치 후 수동 재시작이 필요합니다.\n\n"
             f"SHA256 ({PACKAGE}) `{digest}`\n")
    run("gh", "release", "create", release, str(dest), "--repo", FORK, "--verify-tag",
        "--title", "Navien Smart NRM-35D " + version, "--notes", notes)
    published = api(f"repos/{FORK}/releases/tags/{release}")
    check(any(a.get("digest") == "sha256:" + digest and a["name"] == PACKAGE
              for a in published["assets"]), "Uploaded asset mismatch")


if __name__ == "__main__":
    main(sys.argv[1] == "publish")
