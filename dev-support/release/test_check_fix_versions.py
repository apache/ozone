#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tests for check_fix_versions.py. Run: cd dev-support/release && python3 -m unittest test_check_fix_versions -v"""

import contextlib
import http.client
import io
import json
import os
import shutil
import socket
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.parse
from unittest import mock

import check_fix_versions


class TestParseSubject(unittest.TestCase):

  CASES = [
    ('HDDS-13799. Revert "HDDS-12982. Reduce log level for snapshot validation failure (#8851)" (#9162)',
     ("HDDS-13799", ["HDDS-12982"])),
    ('Revert "HDDS-15287. Remove unused deferred/async RPC (#10280)"', (None, ["HDDS-15287"])),
    ("HDDS-15052. Revert HDDS-14040. Ozone client hang for data write in failure scenario (#10140)",
     ("HDDS-15052", ["HDDS-14040"])),
    ("HDDS-13808. Revert of HDDS-13792. (#9168)", ("HDDS-13808", ["HDDS-13792"])),
    ("HDDS-17841. Revert to ubuntu-24.04 (#12072)", ("HDDS-17841", [])),
    ("Merge branch 'HDDS-14496-zdu'", (None, [])),
    ("Revert \"Merge branch 'HDDS-8342' into master-merge-object-ttl\"", (None, [])),
    ("Improve setSafeMode handling in OzoneManager.", (None, [])),
    ("HDDS-12345. Follow-up of HDDS-9 (#1)", ("HDDS-12345", [])),
    ("HDDS-123: fix typo", ("HDDS-123", [])),
    ("HDDS-123 fix typo", ("HDDS-123", [])),
    # A revert of a revert applies the change again.
    ('Reapply "HDDS-13594. Use a different endpoint for fetching the OM checkpoint tarball. (#8963)"',
     ("HDDS-13594", [])),
    ('Revert "Revert "HDDS-1. Original (#1)""', ("HDDS-1", [])),
    ('Revert "HDDS-2. Revert "HDDS-1. Original (#1)" (#2)"', ("HDDS-1", ["HDDS-2"])),
    ('HDDS-3. Revert "Revert "HDDS-1. Original (#1)""', ("HDDS-3", [])),
    ("HDDS-3. Allow revert and revert HDDS-1", ("HDDS-3", ["HDDS-1"])),
  ]

  def test_parse_subject(self):
    for subject, expected in self.CASES:
      with self.subTest(subject=subject):
        self.assertEqual(check_fix_versions.parse_subject(subject), expected)


class TestCollectGit(unittest.TestCase):

  def setUp(self):
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.repo = tmp.name
    self.git("init", "-q", "-b", "main")

  def git(self, *args):
    config = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"]
    return subprocess.run(["git", *config, *args], cwd=self.repo,
                          check=True, capture_output=True, text=True).stdout.strip()

  def commit(self, subject):
    self.git("commit", "-q", "--allow-empty", "-m", subject)
    return self.git("rev-parse", "--short", "HEAD")

  def build_history(self):
    # rel-1.1 is on a side branch, not an ancestor of main, like Ozone release tags.
    self.commit("HDDS-1. a")
    self.git("checkout", "-q", "-b", "rel")
    self.commit("HDDS-2. cherry")
    self.git("tag", "rel-1.1")
    self.git("checkout", "-q", "main")
    self.commit("HDDS-2. original")
    self.commit("HDDS-3. b")
    self.revert_sha = self.commit('Revert "HDDS-3. b"')
    self.commit("no key")
    self.git("update-ref", "refs/remotes/upstream/main", "main")

  def test_range_and_since_history(self):
    self.build_history()
    info = check_fix_versions.collect_git("rel-1.1", "main", "upstream", cwd=self.repo)
    self.assertEqual(set(info.committed), {"HDDS-2", "HDDS-3"})
    self.assertEqual(info.reverted, {"HDDS-3": [self.revert_sha]})
    self.assertEqual(info.unkeyed_count, 1)
    self.assertEqual(info.commit_count, 4)
    self.assertEqual(info.since_keys, {"HDDS-1", "HDDS-2"})
    self.assertEqual(info.ref_sha, self.git("rev-parse", "--short", "main"))

  def test_committed_again_after_revert(self):
    # HDDS-17783: committed, reverted, then committed again under the same key.
    self.build_history()
    self.commit("HDDS-3. b again")
    info = check_fix_versions.collect_git("rel-1.1", "main", "upstream", cwd=self.repo)
    self.assertEqual(info.reverted, {})

  def test_other_branch_shas(self):
    self.build_history()
    self.git("checkout", "-q", "-b", "feature")
    sha = self.commit("HDDS-9. feature work")
    self.git("update-ref", "refs/remotes/upstream/feature", "HEAD")
    self.git("checkout", "-q", "main")
    self.git("branch", "-q", "-D", "feature")
    info = check_fix_versions.collect_git("rel-1.1", "main", "upstream", cwd=self.repo)
    self.assertEqual(info.other_branch_shas, {"HDDS-9": sha})
    self.git("symbolic-ref", "refs/remotes/upstream/HEAD", "refs/remotes/upstream/feature")
    self.assertEqual(check_fix_versions.branches_containing(sha, "upstream", cwd=self.repo), ["upstream/feature"])

  def test_annotated_tag_ref(self):
    self.build_history()
    self.git("tag", "-a", "-m", "release", "rel-2", "main")
    info = check_fix_versions.collect_git("rel-1.1", "rel-2", "upstream", cwd=self.repo)
    self.assertEqual(info.ref_sha, self.git("rev-parse", "--short", "main"))

  @unittest.skipUnless(shutil.which("ssh-keygen"), "needs ssh-keygen")
  def test_show_signature_config(self):
    self.build_history()
    self.git("config", "log.showSignature", "true")
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", "key"], cwd=self.repo, check=True)
    self.git("-c", "gpg.format=ssh", "-c", "user.signingkey=key.pub", "commit", "-q", "-S", "--allow-empty",
             "-m", "HDDS-4. signed")
    info = check_fix_versions.collect_git("rel-1.1", "main", "upstream", cwd=self.repo)
    self.assertIn("HDDS-4", info.committed)
    self.assertEqual(info.unkeyed_count, 1)

  def test_unknown_remote(self):
    # A wrong --remote would silently move "only on other branches" issues to "no commit found".
    self.build_history()
    with self.assertRaises(check_fix_versions.GitError) as ctx:
      check_fix_versions.collect_git("rel-1.1", "main", "upstrem", cwd=self.repo)
    self.assertIn("--remote", str(ctx.exception))
    self.assertIn("upstrem", str(ctx.exception))

  def test_missing_revision(self):
    self.build_history()
    with self.assertRaises(check_fix_versions.GitError) as ctx:
      check_fix_versions.collect_git("no-such-tag", "main", "upstream", cwd=self.repo)
    self.assertIn("no-such-tag", str(ctx.exception))


def raw_issue(key, status="Resolved", resolution="Fixed", fix=(), issue_type="Bug", subtasks=()):
  return {"key": key, "fields": {
    "summary": f"Summary of {key}",
    "status": {"name": status},
    "resolution": {"name": resolution} if resolution else None,
    "fixVersions": [{"name": v} for v in fix],
    "issuetype": {"name": issue_type},
    "subtasks": [{"key": k} for k in subtasks],
  }}


class FakeJira:
  """Answers /search requests: fixVersion queries from `by_version`, key queries from `by_key`."""

  def __init__(self, by_version=(), by_key=(), children=(), page_size=1000, fail_on_calls=(), error=None, body=None):
    self.by_version = list(by_version)
    self.by_key = {i["key"]: i for i in by_key}
    self.children = list(children)  # (child, epic) pairs for Epic Link queries
    self.page_size = page_size
    self.fail_on_calls = set(fail_on_calls)
    self.error = error  # raised on the failing calls instead of HTTP 500
    self.body = body  # returned on the failing calls instead of raising
    self.calls = []

  def __call__(self, url, timeout=None):
    self.calls.append((url, timeout))
    if len(self.calls) in self.fail_on_calls:
      if self.body is not None:
        return io.BytesIO(self.body)
      raise self.error or urllib.error.HTTPError(url, 500, "Server Error", {}, None)
    params = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
    jql = params["jql"]
    if "fixVersion" in jql:
      issues = self.by_version
    elif "Epic Link" in jql:
      epics = jql[jql.index("(") + 1:jql.index(")")].split(", ")
      issues = [{"key": c, "fields": {check_fix_versions.EPIC_LINK: e}} for c, e in self.children if e in epics]
    else:
      keys = jql[jql.index("(") + 1:jql.rindex(")")].split(",")
      issues = [self.by_key[k.strip()] for k in keys if k.strip() in self.by_key]
    start = int(params.get("startAt", 0))
    page = issues[start:start + self.page_size]
    return io.BytesIO(json.dumps({"startAt": start, "total": len(issues), "issues": page}).encode())

  def params(self, i):
    return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(self.calls[i][0]).query))


class TestJira(unittest.TestCase):

  def patch(self, fake):
    stack = contextlib.ExitStack()
    self.addCleanup(stack.close)
    stack.enter_context(mock.patch.object(check_fix_versions.urllib.request, "urlopen", fake))
    stack.enter_context(mock.patch.object(check_fix_versions.time, "sleep"))
    stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
    return fake

  def test_pagination(self):
    fake = self.patch(FakeJira(by_version=[raw_issue(f"HDDS-{i}") for i in range(300)], page_size=200))
    issues = check_fix_versions.search('project = HDDS AND fixVersion = "2.3.0"')
    self.assertEqual(len(issues), 300)
    self.assertEqual([fake.params(i)["startAt"] for i in range(2)], ["0", "200"])
    self.assertEqual({fake.params(i)["maxResults"] for i in range(2)}, {"200"})
    self.assertEqual({timeout for _, timeout in fake.calls}, {120})

  def test_control_characters(self):
    body = b'{"startAt": 0, "total": 1, "issues": [{"key": "HDDS-1", "fields": {"summary": "a\x07b"}}]}'
    with mock.patch.object(check_fix_versions.urllib.request, "urlopen", return_value=io.BytesIO(body)):
      issues = check_fix_versions.search("key = HDDS-1")
    self.assertEqual(issues[0]["fields"]["summary"], "a\x07b")

  def test_key_batches(self):
    keys = {f"HDDS-{i}" for i in range(250)}
    fake = self.patch(FakeJira(by_key=[raw_issue(k) for k in keys]))
    issues = check_fix_versions.fetch_issues("2.3.0", keys)
    self.assertEqual(set(issues), keys)
    self.assertEqual(len(fake.calls), 4)
    for i in range(1, 4):
      params = fake.params(i)
      self.assertEqual(params["validateQuery"], "false")
      self.assertLessEqual(params["jql"].count("HDDS-"), 100)

  def test_missing_key_is_absent(self):
    self.patch(FakeJira(by_key=[raw_issue("HDDS-1")]))
    issues = check_fix_versions.fetch_issues("2.3.0", {"HDDS-1", "HDDS-99999999"})
    self.assertEqual(set(issues), {"HDDS-1"})

  def test_epic_children(self):
    # Jira lists only sub-task issues in "subtasks"; tasks join an epic through Epic Link.
    fake = self.patch(FakeJira(by_version=[
        raw_issue("HDDS-1", fix=["2.3.0"], issue_type="Epic", subtasks=["HDDS-2"]),
        raw_issue("HDDS-5", fix=["2.3.0"])], children=[("HDDS-3", "HDDS-1"), ("HDDS-4", "HDDS-1")]))
    issues = check_fix_versions.fetch_issues("2.3.0", set())
    self.assertEqual(issues["HDDS-1"].subtasks, ["HDDS-2", "HDDS-3", "HDDS-4"])
    self.assertEqual(issues["HDDS-5"].subtasks, [])
    self.assertEqual(fake.params(1)["fields"], check_fix_versions.EPIC_LINK)

  def test_retries(self):
    # On Python 3.9 socket.timeout is not a TimeoutError, and IncompleteRead is not an OSError.
    not_found = urllib.error.HTTPError("url", 404, "Not Found", {}, None)
    cases = [  # name, failing calls, error, body, calls made, search succeeds
      ("500 once", [2], None, None, 3, True),
      ("timeout once", [2], socket.timeout("timed out"), None, 3, True),
      ("500 on every attempt", [2, 3, 4], None, None, 4, False),
      ("connection dropped on every attempt", [2, 3, 4], http.client.IncompleteRead(b""), None, 4, False),
      ("404 is not retried", [2], not_found, None, 2, False),
      ("bad JSON is not retried", [2], None, b"not json", 2, False),
    ]
    for name, fail_on_calls, error, body, calls, succeeds in cases:
      with self.subTest(name):
        fake = self.patch(FakeJira(by_version=[raw_issue(f"HDDS-{i}") for i in range(300)], page_size=200,
                                   fail_on_calls=fail_on_calls, error=error, body=body))
        if succeeds:
          self.assertEqual(len(check_fix_versions.search('fixVersion = "2.3.0"')), 300)
        else:
          with self.assertRaises(check_fix_versions.JiraError) as ctx:
            check_fix_versions.search('fixVersion = "2.3.0"')
          self.assertIn(fake.calls[1][0], str(ctx.exception))
        self.assertEqual(len(fake.calls), calls)

  def test_from_json(self):
    issue = check_fix_versions.Issue.from_json(
        raw_issue("HDDS-1", status="Open", resolution=None, fix=["2.2.1", "2.3.0"], subtasks=["HDDS-2"]))
    self.assertIsNone(issue.resolution)
    self.assertEqual(issue.status, "Open")
    self.assertEqual(issue.fix_versions, ["2.2.1", "2.3.0"])
    self.assertEqual(issue.subtasks, ["HDDS-2"])
    self.assertEqual(issue.summary, "Summary of HDDS-1")
    self.assertEqual(issue.issue_type, "Bug")

  def test_fixture_round_trip(self):
    issues = {"HDDS-1": check_fix_versions.Issue.from_json(raw_issue("HDDS-1", fix=["2.3.0"]))}
    with tempfile.TemporaryDirectory() as tmp:
      path = os.path.join(tmp, "jira.json")
      check_fix_versions.save_fixture(path, issues)
      self.assertEqual(check_fix_versions.load_fixture(path), issues)


def issue(key, status="Resolved", resolution="Fixed", fix=(), issue_type="Bug", subtasks=()):
  return check_fix_versions.Issue(key, f"Summary of {key}", status, resolution, list(fix), issue_type, list(subtasks))


def git_info(committed=(), reverted=None, since=(), other=None):
  return check_fix_versions.GitInfo(
      ref_sha="abc", commit_count=len(committed), unkeyed_count=0,
      committed={k: ["c1"] for k in committed}, reverted=reverted or {},
      since_keys=set(since), other_branch_shas=other or {})


class TestClassify(unittest.TestCase):

  def classify(self, git, issues, version="2.3.0"):
    return check_fix_versions.classify(git, {i.key: i for i in issues}, version, lambda key: [f"upstream/{key}"])

  def section_of(self, report, key):
    found = [sid for sid, entries in report.review.items() for e in entries if e.key == key]
    if any(e.key == key for e in report.safe):
      found.append("safe")
    return found

  def assert_section(self, report, key, section):
    self.assertEqual(self.section_of(report, key), [section])

  def test_safe(self):
    for resolution in ("Fixed", "Implemented", "Done", "Resolved"):
      with self.subTest(resolution=resolution):
        report = self.classify(git_info(committed=["HDDS-1"]),
                               [issue("HDDS-1", status="Closed", resolution=resolution)])
        self.assert_section(report, "HDDS-1", "safe")

  def test_direction_one(self):
    git = git_info(committed=["HDDS-1", "HDDS-2", "HDDS-3", "HDDS-4", "HDDS-5", "HDDS-6"],
                   reverted={"HDDS-2": ["r1"]}, since=["HDDS-3"])
    report = self.classify(git, [
        issue("HDDS-2"), issue("HDDS-3"),
        issue("HDDS-4", status="Open", resolution=None),
        issue("HDDS-5", resolution="Won't Fix"),
        issue("HDDS-6", fix=["2.2.0"])])
    self.assert_section(report, "HDDS-1", "missing_unknown")
    self.assertIsNone(report.review["missing_unknown"][0].issue)
    self.assert_section(report, "HDDS-2", "missing_reverted")
    self.assert_section(report, "HDDS-3", "missing_since")
    self.assert_section(report, "HDDS-4", "missing_unresolved")
    self.assert_section(report, "HDDS-5", "missing_resolution")
    self.assert_section(report, "HDDS-6", "missing_other_versions")

  def test_status_before_since(self):
    # HDDS-8873: an early commit (marking a test flaky) shipped in <since>, but the issue is not fixed yet.
    git = git_info(committed=["HDDS-1", "HDDS-2"], since=["HDDS-1", "HDDS-2"])
    report = self.classify(git, [issue("HDDS-1", status="Patch Available", resolution=None),
                                 issue("HDDS-2", resolution="Cannot Reproduce")])
    self.assert_section(report, "HDDS-1", "missing_unresolved")
    self.assert_section(report, "HDDS-2", "missing_resolution")

  def test_bulk_excludes_counterexamples(self):
    git = git_info(committed=["HDDS-1", "HDDS-2", "HDDS-3", "HDDS-14977"], reverted={"HDDS-2": ["r1"]},
                   since=["HDDS-3"])
    git.committed["HDDS-2"] = ["c1", "c2"]
    report = self.classify(git, [
        issue("HDDS-1", status="Closed", resolution="Duplicate", fix=["2.1.0"]),
        issue("HDDS-2"), issue("HDDS-3"),
        issue("HDDS-14977", fix=["2.3.0"])], version="2.2.0")
    self.assertEqual(report.safe, [])
    self.assert_section(report, "HDDS-1", "missing_resolution")
    self.assert_section(report, "HDDS-2", "missing_reverted")
    self.assert_section(report, "HDDS-3", "missing_since")
    self.assert_section(report, "HDDS-14977", "missing_other_versions")

  def test_direction_three(self):
    git = git_info(committed=["HDDS-17300", "HDDS-2", "HDDS-3"], reverted={"HDDS-3": ["r1"]})
    report = self.classify(git, [
        issue("HDDS-17300", status="Open", resolution=None, fix=["2.3.0"]),
        issue("HDDS-2", resolution="Won't Fix", fix=["2.3.0"]),
        issue("HDDS-3", fix=["2.3.0"])])
    self.assert_section(report, "HDDS-17300", "wrong_status_unresolved")
    self.assert_section(report, "HDDS-2", "wrong_status_resolution")
    self.assert_section(report, "HDDS-3", "wrong_status_reverted")

  def test_direction_two(self):
    git = git_info(committed=["HDDS-20"], reverted={"HDDS-1": ["r1"]}, since=["HDDS-4"], other={"HDDS-5": "s5"})
    report = self.classify(git, [
        issue("HDDS-1", fix=["2.3.0"]),
        issue("HDDS-2", status="Open", resolution=None, fix=["2.3.0"]),
        issue("HDDS-3", resolution="Duplicate", fix=["2.3.0"]),
        issue("HDDS-4", fix=["2.3.0"]),
        issue("HDDS-5", fix=["2.3.0"]),
        issue("HDDS-6", fix=["2.3.0"], subtasks=["HDDS-20", "HDDS-21"]),
        issue("HDDS-7", fix=["2.3.0"], issue_type="Epic"),
        issue("HDDS-8", fix=["2.3.0"])])
    for key, section in [("HDDS-1", "extra_reverted"), ("HDDS-2", "extra_unresolved"), ("HDDS-3", "extra_resolution"),
                         ("HDDS-4", "extra_since"), ("HDDS-5", "extra_other_branch"), ("HDDS-6", "extra_umbrella"),
                         ("HDDS-7", "extra_umbrella"), ("HDDS-8", "extra_no_commit")]:
      with self.subTest(key=key):
        self.assert_section(report, key, section)
    clues = {e.key: e.clue for e in report.review["extra_other_branch"] + report.review["extra_umbrella"]}
    self.assertIn("upstream/HDDS-5", clues["HDDS-5"])
    self.assertIn("HDDS-20", clues["HDDS-6"])
    self.assertNotIn("HDDS-21", clues["HDDS-6"])

  def test_delivered_epic_is_fixed(self):
    report = self.classify(git_info(), [issue("HDDS-1", resolution="Delivered", fix=["2.3.0"], issue_type="Epic")])
    self.assert_section(report, "HDDS-1", "extra_umbrella")

  def test_epic_with_commit_before_since(self):
    # HDDS-10611: the design doc commit of the epic shipped in 2.2.0, the subtasks later.
    report = self.classify(git_info(since=["HDDS-1"]), [issue("HDDS-1", fix=["2.3.0"], issue_type="Epic")])
    self.assert_section(report, "HDDS-1", "extra_umbrella")

  def test_since_before_other_branch(self):
    # Most issues shipped in <since> are also on older release branches as backports.
    report = self.classify(git_info(since=["HDDS-1"], other={"HDDS-1": "s1"}), [issue("HDDS-1", fix=["2.3.0"])])
    self.assert_section(report, "HDDS-1", "extra_since")

  def test_umbrella_parent_only(self):
    report = self.classify(git_info(), [issue("HDDS-1", fix=["2.3.0"], subtasks=["HDDS-2"])])
    self.assert_section(report, "HDDS-1", "extra_umbrella")

  def test_correct_issue_not_listed(self):
    report = self.classify(git_info(committed=["HDDS-1"]), [issue("HDDS-1", fix=["2.2.1", "2.3.0"])])
    self.assertEqual(report.safe, [])
    self.assertEqual(report.review, {})

  def test_empty_range(self):
    report = self.classify(git_info(), [issue("HDDS-1", fix=["2.3.0"]), issue("HDDS-2", fix=["2.3.0"])])
    self.assertEqual(report.safe, [])
    self.assertEqual([e.key for e in report.review["extra_no_commit"]], ["HDDS-1", "HDDS-2"])

  def test_revert_target_only(self):
    report = self.classify(git_info(reverted={"HDDS-1": ["r1"]}), [])
    self.assertEqual(report.safe, [])
    self.assertEqual(report.review, {})

  def test_sorted_by_key_number(self):
    report = self.classify(git_info(committed=["HDDS-10", "HDDS-9"]), [issue("HDDS-10"), issue("HDDS-9")])
    self.assertEqual([e.key for e in report.safe], ["HDDS-9", "HDDS-10"])

  def test_section_groups_are_contiguous(self):
    groups = [group for _, group, *_ in check_fix_versions.SECTIONS]
    runs = [g for n, g in enumerate(groups) if n == 0 or groups[n - 1] != g]
    self.assertEqual(runs, [check_fix_versions.MISSING, check_fix_versions.WRONG_STATUS, check_fix_versions.EXTRA])


class TestMain(unittest.TestCase):

  ARGS = ["--fix-version", "2.3.0", "--since", "ozone-2.2.0", "--ref", "main"]

  def run_main(self, args, git=None, issues=None, git_error=None, jira_error=None):
    git = git or git_info()
    patches = [
      mock.patch.object(check_fix_versions, "collect_git", side_effect=git_error, return_value=git),
      mock.patch.object(check_fix_versions, "fetch_issues", side_effect=jira_error, return_value=issues or {}),
    ]
    out, err = io.StringIO(), io.StringIO()
    with contextlib.ExitStack() as stack:
      for p in patches:
        stack.enter_context(p)
      stack.enter_context(contextlib.redirect_stdout(out))
      stack.enter_context(contextlib.redirect_stderr(err))
      code = check_fix_versions.main(args)
    return code, out.getvalue(), err.getvalue()

  def test_prints_report(self):
    git = git_info(committed=["HDDS-2", "HDDS-1"])
    code, out, _ = self.run_main(self.ARGS, git, {"HDDS-1": issue("HDDS-1"), "HDDS-2": issue("HDDS-2")})
    self.assertEqual(code, 1)
    self.assertEqual(out.splitlines()[:2], ["Fix version 2.3.0, git ozone-2.2.0..main: 2 commits "
                                            "(0 without a Jira key, skipped)", "2 to add, 0 to review"])

  def test_nothing_to_list(self):
    code, out, _ = self.run_main(self.ARGS, git_info(committed=["HDDS-1"]), {"HDDS-1": issue("HDDS-1", fix=["2.3.0"])})
    self.assertEqual(code, 0)
    self.assertIn("0 to add, 0 to review", out)

  def test_git_error(self):
    code, out, err = self.run_main(self.ARGS, git_error=check_fix_versions.GitError("unknown revision x"))
    self.assertEqual((code, out), (2, ""))
    self.assertIn("unknown revision x", err)

  def test_jira_error(self):
    code, out, err = self.run_main(self.ARGS, jira_error=check_fix_versions.JiraError("https://x: timed out"))
    self.assertEqual((code, out), (2, ""))
    self.assertIn("timed out", err)

  def test_load_jira_skips_network(self):
    with tempfile.TemporaryDirectory() as tmp:
      path = os.path.join(tmp, "jira.json")
      check_fix_versions.save_fixture(path, {"HDDS-1": issue("HDDS-1", fix=["2.3.0"])})
      with mock.patch.object(check_fix_versions, "collect_git", return_value=git_info(committed=["HDDS-1"])), \
          mock.patch.object(check_fix_versions.urllib.request, "urlopen") as urlopen, \
          contextlib.redirect_stdout(io.StringIO()):
        code = check_fix_versions.main(self.ARGS + ["--load-jira", path])
    self.assertEqual(code, 0)
    urlopen.assert_not_called()

  def test_save_jira(self):
    with tempfile.TemporaryDirectory() as tmp:
      path = os.path.join(tmp, "jira.json")
      issues = {"HDDS-1": issue("HDDS-1", fix=["2.3.0"])}
      self.run_main(self.ARGS + ["--save-jira", path], git_info(committed=["HDDS-1"]), issues)
      self.assertEqual(check_fix_versions.load_fixture(path), issues)

  def test_missing_fixture(self):
    with mock.patch.object(check_fix_versions, "collect_git", return_value=git_info()), \
        contextlib.redirect_stderr(io.StringIO()) as err, contextlib.redirect_stdout(io.StringIO()) as out:
      code = check_fix_versions.main(self.ARGS + ["--load-jira", "/nonexistent/jira.json"])
    self.assertEqual((code, out.getvalue()), (2, ""))
    self.assertIn("/nonexistent/jira.json", err.getvalue())


class TestRender(unittest.TestCase):

  def render(self, report, git=None):
    return check_fix_versions.render(report, git or git_info(), "ozone-2.2.0", "main", "2.3.0").splitlines()

  def entry(self, key, clue="", **kwargs):
    return check_fix_versions.Entry(key, issue(key, **kwargs), clue)

  def test_header_then_sections(self):
    report = check_fix_versions.Report([self.entry("HDDS-1")], {
        "missing_reverted": [self.entry("HDDS-2"), self.entry("HDDS-3")],
        "extra_umbrella": [self.entry("HDDS-4", fix=["2.3.0"])]})
    lines = self.render(report)
    self.assertEqual(lines[:5], ["Fix version 2.3.0, git ozone-2.2.0..main: 0 commits (0 without a Jira key, skipped)",
                                 "1 to add, 3 to review", "Columns: key, other fix versions, clue, summary.", "",
                                 "== In git, no 2.3.0 in Jira"])
    self.assertIn("Reverted (2). Add 2.3.0 only if the change was applied again.", lines)

  def test_sections_follow_display_order(self):
    report = check_fix_versions.Report([], {
        "extra_umbrella": [self.entry("HDDS-1")], "extra_no_commit": [self.entry("HDDS-2")],
        "missing_since": [self.entry("HDDS-3")]})
    lines = self.render(report)
    headers = [line for line in lines if line.startswith("== ")]
    self.assertEqual(headers, ["== In git, no 2.3.0 in Jira", "== Not in git, 2.3.0 in Jira"])
    details = lines[lines.index(headers[0]):]
    order = [line.split(" (")[0] for line in details if line[:1].isupper() and " (" in line]
    self.assertEqual(order, ["Also in ozone-2.2.0", "No commit found", "Umbrella issue"])

  def test_long_values_are_shortened(self):
    long_summary = "x" * 100
    report = check_fix_versions.Report([], {"extra_no_commit": [self.entry("HDDS-1")]})
    report.review["extra_no_commit"][0].issue.summary = long_summary
    row = next(line for line in self.render(report) if line.startswith("  HDDS-1 "))
    self.assertTrue(row.endswith("x" * 57 + "..."))

  def test_safe_rows_show_key_and_summary(self):
    lines = self.render(check_fix_versions.Report([self.entry("HDDS-1")], {"missing_reverted": [self.entry("HDDS-2")]}))
    self.assertEqual([line for line in lines if line.startswith("== ")], ["== In git, no 2.3.0 in Jira"])
    details = lines[lines.index("== In git, no 2.3.0 in Jira"):]
    self.assertEqual(details[2:4], ["Ready to add (1). Add 2.3.0 with Jira bulk edit; no review needed.",
                                    "  HDDS-1      Summary of HDDS-1"])
    self.assertIn('  In Jira bulk edit, choose "Add to existing" for Fix Version/s.', lines)

  def test_jira_search_link(self):
    report = check_fix_versions.Report([self.entry("HDDS-1"), self.entry("HDDS-2")],
                                       {"extra_no_commit": [self.entry("HDDS-3")]})
    links = [line.strip() for line in self.render(report) if "/issues/?jql=" in line]
    prefix = "https://issues.apache.org/jira/issues/?jql="
    self.assertTrue(all(link.startswith(prefix) and " " not in link for link in links))
    queries = [urllib.parse.unquote(link[len(prefix):]) for link in links]
    self.assertEqual(queries, ["key in (HDDS-1, HDDS-2) ORDER BY key", "key in (HDDS-3) ORDER BY key"])

  def test_review_rows(self):
    report = check_fix_versions.Report([], {
        "missing_unknown": [check_fix_versions.Entry("HDDS-1", None, "abc")],
        "extra_no_commit": [self.entry("HDDS-2", fix=["2.2.0", "2.3.0"])]})
    lines = self.render(report)
    self.assertIn("No commit found (1). Remove 2.3.0, unless the work was in another repo (site, helm, docker) "
                  "or under another key.", lines)
    rows = [line.split() for line in lines if line.startswith("  HDDS-")]
    self.assertEqual(rows[0], ["HDDS-1", "-", "abc", "?"])
    self.assertEqual(rows[1][:2], ["HDDS-2", "2.2.0"])  # other fix versions, without 2.3.0


class TestShortList(unittest.TestCase):

  def test_short_list(self):
    self.assertEqual(check_fix_versions.short_list(["a"]), "a")
    self.assertEqual(check_fix_versions.short_list(["a", "b"]), "a, b")
    self.assertEqual(check_fix_versions.short_list(["a", "b", "c", "d"]), "a, b +2")


if __name__ == "__main__":
  unittest.main()
