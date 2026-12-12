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
"""Check Jira fix versions of HDDS issues against the commits of a release.

Lists issues whose fix version does not match the git history in <since>..<ref>,
split into "safe to update" and "needs review". Read-only: it never runs git fetch and never writes to Jira.

Usage: check_fix_versions.py --fix-version 2.3.0 --since ozone-2.2.0 [--ref HEAD] [--remote upstream]
"""

from __future__ import annotations

import argparse
import dataclasses
import http.client
import json
import re
import subprocess
import sys
import time
from typing import Callable
import urllib.error
import urllib.parse
import urllib.request

COMMITTER_KEY = re.compile(r"^(HDDS-\d+)\b")
REVERTED_KEY = re.compile(r"\bRevert(?:\s+of)?\s+\"?(HDDS-\d+)\b", re.IGNORECASE)
# A revert of a revert applies the change again: 'Reapply "HDDS-1', 'Revert "Revert "HDDS-1'
REAPPLIED_KEY = re.compile(r"\b(?:Reapply\s+\"|Revert\s+\"(?:HDDS-\d+\.\s*)?Revert\s+\")(HDDS-\d+)\b", re.IGNORECASE)

JIRA_URL = "https://issues.apache.org/jira"
FIELDS = "summary,status,resolution,fixVersions,issuetype,subtasks"
EPIC_LINK = "customfield_12311120"
PAGE_SIZE = 200  # 1000 per page failed with HTTP 500 more often
KEY_BATCH = 100
TIMEOUT = 120
ATTEMPTS = 3  # ASF Jira sometimes answers 500 or takes minutes
RETRY_DELAY = 10

RESOLVED_STATUSES = frozenset(("Resolved", "Closed"))
ALLOWED_RESOLUTIONS = frozenset(("Fixed", "Implemented", "Done", "Resolved", "Delivered"))  # Delivered: epics

MISSING = "In git, no {version} in Jira"
WRONG_STATUS = "In git, {version} in Jira, wrong status"
EXTRA = "Not in git, {version} in Jira"
BULK_UPDATE = "the branch-cut bulk update moves it"

# Shown first, for report.safe.
READY = ("ready", MISSING, "ready to add", "Add {version} with Jira bulk edit; no review needed.")

# Review sections in report order: (id, group, name, action). {version} and {since} are filled in by render.
SECTIONS = [
  ("missing_unknown", MISSING, "key not in Jira", "Find the issue the commit meant, and add {version} there."),
  ("missing_reverted", MISSING, "reverted", "Add {version} only if the change was applied again."),
  ("missing_since", MISSING, "also in {since}", "Usually add {version}; backports keep both versions."),
  ("missing_unresolved", MISSING, "not resolved", "Resolve it and add {version}, if the work is done."),
  ("missing_resolution", MISSING, "resolved as not fixed",
   "Correct the resolution and add {version}, if the commit is the fix."),
  ("missing_other_versions", MISSING, "has other versions",
   "Add {version} if this commit is part of the work; skip follow-ups of other releases."),
  ("wrong_status_unresolved", WRONG_STATUS, "not resolved",
   f"Resolve it if the work is done; otherwise {BULK_UPDATE}."),
  ("wrong_status_resolution", WRONG_STATUS, "resolved as not fixed",
   "Correct the resolution if the commit is the fix; otherwise remove {version}."),
  ("wrong_status_reverted", WRONG_STATUS, "reverted", "Remove {version}, unless the change was applied again."),
  ("extra_reverted", EXTRA, "reverted", "Remove {version}."),
  ("extra_unresolved", EXTRA, "not resolved", f"Nothing now; {BULK_UPDATE} to the next version."),
  ("extra_resolution", EXTRA, "resolved as not fixed", "Remove {version}."),
  ("extra_since", EXTRA, "only in {since}", "Remove {version}; it shipped in {since}."),
  ("extra_other_branch", EXTRA, "only on other branches",
   "Remove {version}, unless the branch is merged before the release."),
  ("extra_no_commit", EXTRA, "no commit found",
   "Remove {version}, unless the work was in another repo (site, helm, docker) or under another key."),
  ("extra_umbrella", EXTRA, "umbrella issue",
   "Keep {version} if subtasks are in git (see clue); otherwise move it to the next version."),
]


def parse_subject(subject: str) -> tuple[str | None, list[str]]:
  """Returns the key a commit was made for, and the keys it reverts.

  A reapplied key is not reverted, and it is the commit's key when the subject has no committer key.
  """
  match = COMMITTER_KEY.match(subject)
  reapplied = REAPPLIED_KEY.findall(subject)
  key = match.group(1) if match else (reapplied[0] if reapplied else None)
  return key, [k for k in REVERTED_KEY.findall(subject) if k not in reapplied]


class GitError(Exception):
  pass


@dataclasses.dataclass
class GitInfo:
  ref_sha: str
  commit_count: int
  unkeyed_count: int  # commits with neither a committer nor a reverted key
  committed: dict[str, list[str]]  # committer key -> short shas in <since>..<ref>
  reverted: dict[str, list[str]]  # reverted key -> short shas of the reverting commits in range
  since_keys: set[str]  # committer keys anywhere in `git log <since>`
  other_branch_shas: dict[str, str]  # committer key -> one short sha only on other <remote> branches


def run_git(args: list[str], cwd: str | None) -> str:
  # log.showSignature would mix "No signature" lines into git log output.
  result = subprocess.run(["git", "-c", "log.showSignature=false", *args], cwd=cwd, capture_output=True, text=True)
  if result.returncode != 0:
    raise GitError(f"git {' '.join(args)}: {result.stderr.strip()}")
  return result.stdout


def log(args: list[str], cwd: str | None) -> list[tuple[str, str]]:
  output = run_git(["log", "--format=%h%x09%s", *args], cwd)
  return [tuple(line.split("\t", 1)) for line in output.splitlines()]


def collect_git(since: str, ref: str, remote: str, cwd: str | None = None) -> GitInfo:
  for rev in (since, ref):
    try:
      run_git(["rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}"], cwd)
    except GitError:
      raise GitError(f"unknown revision {rev}, fetch it first") from None
  if not run_git(["for-each-ref", "--count=1", f"refs/remotes/{remote}"], cwd).strip():
    raise GitError(f"no branches found for remote {remote}, set --remote to the apache/ozone remote")
  ref_sha = run_git(["rev-parse", "--short", f"{ref}^{{commit}}"], cwd).strip()

  commits = log([f"{since}..{ref}"], cwd)
  committed: dict[str, list[str]] = {}
  reverted: dict[str, list[str]] = {}
  unkeyed = 0
  for sha, subject in commits:  # newest first
    key, reverted_keys = parse_subject(subject)
    if key:
      committed.setdefault(key, []).append(sha)
    for k in reverted_keys:
      if k not in committed:  # otherwise a later commit applied the change again
        reverted.setdefault(k, []).append(sha)
    if not key and not reverted_keys:
      unkeyed += 1

  # Release tags are not ancestors of master, so a commit cherry-picked into <since> shows up again in the range
  # under another hash. Keys seen in <since> mark such cases for review.
  since_keys: set[str] = set()
  for _, subject in log([since], cwd):
    key = parse_subject(subject)[0]
    if key:
      since_keys.add(key)

  other_branch_shas: dict[str, str] = {}
  for sha, subject in log([f"--remotes={remote}", f"^{ref}", f"^{since}"], cwd):
    key = parse_subject(subject)[0]
    if key:
      other_branch_shas.setdefault(key, sha)

  return GitInfo(ref_sha, len(commits), unkeyed, committed, reverted, since_keys, other_branch_shas)


def branches_containing(sha: str, remote: str, cwd: str | None = None) -> list[str]:
  output = run_git(["branch", "-r", "--contains", sha, "--list", f"{remote}/*"], cwd)
  return [line.strip() for line in output.splitlines() if "->" not in line]  # skip "<remote>/HEAD -> ..."


class JiraError(Exception):
  pass


@dataclasses.dataclass
class Issue:
  key: str
  summary: str
  status: str
  resolution: str | None
  fix_versions: list[str]
  issue_type: str
  subtasks: list[str]

  @classmethod
  def from_json(cls, raw: dict) -> Issue:
    fields = raw["fields"]
    resolution = fields.get("resolution")
    return cls(raw["key"], fields["summary"], fields["status"]["name"], resolution["name"] if resolution else None,
               [v["name"] for v in fields["fixVersions"]], fields["issuetype"]["name"],
               [t["key"] for t in fields["subtasks"]])


def get_json(url: str) -> dict:
  for attempt in range(1, ATTEMPTS + 1):
    try:
      with urllib.request.urlopen(url, timeout=TIMEOUT) as response:
        return json.loads(response.read().decode("utf-8"), strict=False)
    except json.JSONDecodeError as e:
      raise JiraError(f"{url}: {e}") from None
    except (OSError, http.client.HTTPException) as e:  # URLError and socket.timeout are OSError
      client_error = isinstance(e, urllib.error.HTTPError) and e.code < 500
      if client_error or attempt == ATTEMPTS:
        raise JiraError(f"{url}: {e}") from None
      print(f"Retrying Jira request after: {e}", file=sys.stderr)
      time.sleep(RETRY_DELAY)


def search(jql: str, validate: bool = True, fields: str = FIELDS) -> list[dict]:
  """Returns all issues matching the query, as raw JSON objects."""
  issues: list[dict] = []
  while True:
    params = {"jql": jql, "fields": fields, "startAt": len(issues), "maxResults": PAGE_SIZE}
    if not validate:
      params["validateQuery"] = "false"
    page = get_json(f"{JIRA_URL}/rest/api/2/search?{urllib.parse.urlencode(params)}")
    issues.extend(page["issues"])
    if not page["issues"] or len(issues) >= page["total"]:
      return issues


def fetch_issues(version: str, keys: set[str]) -> dict[str, Issue]:
  """Returns issues with the fix version, plus the given keys. Keys unknown to Jira are left out."""
  issues = {}
  for raw in search(f'project = HDDS AND fixVersion = "{version}"'):
    issues[raw["key"]] = Issue.from_json(raw)
  missing = sorted(keys - issues.keys(), key=key_number)
  for i in range(0, len(missing), KEY_BATCH):
    for raw in search(f"key in ({', '.join(missing[i:i + KEY_BATCH])})", validate=False):
      issues[raw["key"]] = Issue.from_json(raw)
  # "subtasks" has only sub-task issues; tasks join an epic through Epic Link.
  epics = sorted((k for k, i in issues.items() if i.issue_type == "Epic" and version in i.fix_versions), key=key_number)
  for i in range(0, len(epics), KEY_BATCH):
    for raw in search(f'"Epic Link" in ({", ".join(epics[i:i + KEY_BATCH])}) ORDER BY key', fields=EPIC_LINK):
      issues[raw["fields"][EPIC_LINK]].subtasks.append(raw["key"])
  return issues


def key_number(key: str) -> int:
  return int(key.split("-")[1])


def save_fixture(path: str, issues: dict[str, Issue]) -> None:
  with open(path, "w", encoding="utf-8") as f:
    json.dump({k: dataclasses.asdict(v) for k, v in sorted(issues.items())}, f, indent=1)


def load_fixture(path: str) -> dict[str, Issue]:
  with open(path, encoding="utf-8") as f:
    return {k: Issue(**v) for k, v in json.load(f).items()}


@dataclasses.dataclass
class Entry:
  key: str
  issue: Issue | None  # None when Jira does not know the key
  clue: str


@dataclasses.dataclass
class Report:
  safe: list[Entry]
  review: dict[str, list[Entry]]  # section id -> entries, only non-empty sections, in SECTIONS order


def short_list(items: list[str], limit: int = 2) -> str:
  more = len(items) - limit
  return ", ".join(items[:limit]) + (f" +{more}" if more > 0 else "")


def classify(git: GitInfo, issues: dict[str, Issue], version: str,
             branches: Callable[[str], list[str]]) -> Report:
  """Sorts mismatches into sections. Each issue goes into the first matching section only.

  Committed keys are checked by check_committed (missing_* and wrong_status_*), issues with the fix version but no
  commit in range by check_extra (extra_*). Committed issues without the fix version that pass every check are safe.
  """

  def unresolved(issue: Issue) -> bool:
    return issue.status not in RESOLVED_STATUSES

  def not_fixed(issue: Issue) -> bool:
    return issue.resolution not in ALLOWED_RESOLUTIONS

  def reverts(key: str) -> str:
    return "revert " + short_list(git.reverted[key])

  def check_committed(key: str, issue: Issue | None) -> tuple[str, str] | None:
    """Returns (section, clue), ("safe", "") or None when the issue is correct."""
    shas = short_list(git.committed[key])
    if issue is None:
      return "missing_unknown", shas
    if version in issue.fix_versions:
      if unresolved(issue):
        return "wrong_status_unresolved", issue.status
      if not_fixed(issue):
        return "wrong_status_resolution", issue.resolution or ""
      if key in git.reverted:
        return "wrong_status_reverted", reverts(key)
      return None
    if key in git.reverted:
      return "missing_reverted", reverts(key)
    if unresolved(issue):
      return "missing_unresolved", issue.status
    if not_fixed(issue):
      return "missing_resolution", issue.resolution or ""
    if key in git.since_keys:
      return "missing_since", shas
    if issue.fix_versions:
      return "missing_other_versions", shas
    return "safe", ""

  def check_extra(key: str, issue: Issue) -> tuple[str, str]:
    if key in git.reverted:
      return "extra_reverted", reverts(key)
    if unresolved(issue):
      return "extra_unresolved", issue.status
    if not_fixed(issue):
      return "extra_resolution", issue.resolution or ""
    if issue.issue_type == "Epic" or issue.subtasks:  # its own commits (e.g. a design doc) say little
      done = [k for k in issue.subtasks if k in git.committed]
      return "extra_umbrella", "subtasks in git: " + (short_list(done) if done else "none")
    if key in git.since_keys:  # before other branches: shipped issues are also on older release branches
      return "extra_since", ""
    if key in git.other_branch_shas:
      return "extra_other_branch", short_list(branches(key))
    return "extra_no_commit", ""

  results = [(key, check_committed(key, issues.get(key))) for key in git.committed]
  results += [(key, check_extra(key, issue)) for key, issue in issues.items()
              if version in issue.fix_versions and key not in git.committed]

  sections: dict[str, list[Entry]] = {}
  for key, result in sorted((r for r in results if r[1]), key=lambda r: key_number(r[0])):
    section, clue = result
    sections.setdefault(section, []).append(Entry(key, issues.get(key), clue))
  review = {sid: sections[sid] for sid, *_ in SECTIONS if sid in sections}
  return Report(sections.get("safe", []), review)


def shorten(text: str, width: int) -> str:
  return text if len(text) <= width else text[:width - 3] + "..."


def render(report: Report, git: GitInfo, since: str, ref: str, version: str) -> str:
  def fill(text: str) -> str:
    return text.format(version=version, since=since)

  def row(entry: Entry) -> str:
    issue = entry.issue
    others = ", ".join(v for v in issue.fix_versions if v != version) if issue else ""
    summary = issue.summary if issue else "?"
    return f"  {entry.key:<11} {shorten(others or '-', 12):<12} {shorten(entry.clue, 28):<28} {shorten(summary, 60)}"

  def search_link(entries: list[Entry]) -> str:
    jql = f"key in ({', '.join(e.key for e in entries)}) ORDER BY key"
    return f"  {JIRA_URL}/issues/?jql={urllib.parse.quote(jql)}"

  review_count = sum(len(entries) for entries in report.review.values())
  lines = [f"Fix version {version}, git {since}..{ref}: {git.commit_count} commits "
           f"({git.unkeyed_count} without a Jira key, skipped)",
           f"{len(report.safe)} to add, {review_count} to review", "Columns: key, other fix versions, clue, summary."]

  entries_of = {READY[0]: report.safe, **report.review}
  present = [(sid, fill(group), fill(name), fill(action)) for sid, group, name, action in [READY, *SECTIONS]
             if entries_of.get(sid)]
  group = None
  for sid, this_group, name, action in present:
    if this_group != group:
      group = this_group
      lines += ["", f"== {group}"]
    entries = entries_of[sid]
    lines += ["", f"{name[0].upper()}{name[1:]} ({len(entries)}). {action}"]
    if sid == READY[0]:
      lines += [f"  {e.key:<11} {shorten(e.issue.summary, 60)}" for e in entries]
      lines += [search_link(entries), '  In Jira bulk edit, choose "Add to existing" for Fix Version/s.']
    else:
      lines += [row(e).rstrip() for e in entries]
      lines.append(search_link(entries))
  return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
  parser.add_argument("--fix-version", required=True, help="Jira fix version of the release, for example 2.3.0")
  parser.add_argument("--since", required=True, help="tag of the previous release, for example ozone-2.2.0")
  parser.add_argument("--ref", default="HEAD", help="release branch or commit to check (default: HEAD)")
  parser.add_argument("--remote", default="upstream", help="remote whose other branches are searched for commits")
  fixture = parser.add_mutually_exclusive_group()
  fixture.add_argument("--save-jira", metavar="PATH", help="save the Jira issues to a JSON file")
  fixture.add_argument("--load-jira", metavar="PATH", help="read the Jira issues from a saved JSON file")
  args = parser.parse_args(argv)

  try:
    git = collect_git(args.since, args.ref, args.remote)
    if args.load_jira:
      issues = load_fixture(args.load_jira)
    else:
      issues = fetch_issues(args.fix_version, set(git.committed))
    if args.save_jira:
      save_fixture(args.save_jira, issues)
    report = classify(git, issues, args.fix_version,
                      lambda key: branches_containing(git.other_branch_shas[key], args.remote))
  except (GitError, JiraError, OSError) as e:
    print(e, file=sys.stderr)
    return 2
  print(render(report, git, args.since, args.ref, args.fix_version))
  return 1 if report.safe or report.review else 0


if __name__ == "__main__":
  sys.exit(main())
