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
"""Tests for the binary distribution dependency check."""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from dependency import check


REPORT = """Lists of 4 third-party dependencies.
     (Apache License, Version 2.0) Example (org.example:lib:2.0.0.Final - no url defined)
     (MIT) Example (org.example:lib:1.2 - no url defined)
     (Apache License, Version 2.0) Ozone (org.apache.ozone:hdds-common:2.4-SNAPSHOT - no url defined)
     (Apache License, Version 2.0) Test (org.example:test:3 - no url defined)
"""


class TestDependency(unittest.TestCase):
    def test_only_packaged_third_party_jars_need_entries(self):
        jars = ["lib-2.0.0.Final.jar", "hdds-common-2.4-SNAPSHOT.jar"]
        self.assertEqual([], check(jars, REPORT, "   org.example:lib"))

    def test_missing_and_stale_entries(self):
        errors = check(["lib-1.2.jar"], REPORT, "org.example:test")
        self.assertEqual(2, len(errors))
        self.assertIn("org.example:lib", errors[0])
        self.assertIn("org.example:test", errors[1])

    def test_versions(self):
        entries = "org.example:lib (1.2, MIT-0)\norg.example:lib (2.0.0.Final)"
        self.assertEqual([], check(["lib-1.2.jar", "lib-2.0.0.Final.jar"], REPORT, entries))
        errors = check(["lib-1.2.jar"], REPORT, entries + "\norg.example:lib")
        self.assertIn("org.example:lib:2.0.0.Final", errors[0])
        errors = check(["lib-1.2.jar"], REPORT, "org.example:lib (2.0.0.Final)")
        self.assertEqual(2, len(errors))
        self.assertIn("org.example:lib:1.2", errors[0])

    def test_malformed_entry(self):
        entries = "org.example:lib\norg.example:stale (2.0.0.Final extra)"
        self.assertIn("Invalid LICENSE.txt entry", check(["lib-1.2.jar"], REPORT, entries)[0])

    def test_unknown_and_ambiguous_jars(self):
        report = REPORT + "(MIT) Other (org.other:lib:1.2 - no url defined)"
        errors = check(["lib-1.2.jar", "lib-1.2-unknown.jar"], report, "")
        self.assertEqual(2, len(errors))
        self.assertIn("No match", errors[0])
        self.assertIn("Ambiguous", errors[1])

    def test_bundled_host(self):
        entries = "org.example:lib\norg.example:embedded (bundled in org.example:lib)"
        self.assertEqual([], check(["lib-1.2.jar"], REPORT, entries))
        self.assertIn("Missing bundled", check(["test-3.jar"], REPORT, entries)[0])

    def test_ratis_android_annotations(self):
        report = "(Apache License) Ratis (org.apache.ratis:ratis-thirdparty-misc:1.1.2 - no url defined)"
        host = "org.apache.ratis:ratis-thirdparty-misc"
        entries = host + "\ncom.google.android:annotations"
        with tempfile.TemporaryDirectory() as tmp:
            jar = Path(tmp) / "ratis-thirdparty-misc-1.1.2.jar"
            with ZipFile(jar, "w") as archive:
                archive.writestr("META-INF/maven/com.google.android/annotations/pom.properties",
                                 "groupId=com.google.android\nartifactId=annotations\nversion=4.1.1.4\n")
            self.assertIn("no packaged JAR", check([jar], report, entries)[0])
            with ZipFile(jar, "a") as archive:
                archive.writestr("android/annotation/TargetApi.class", b"\xca\xfe\xba\xbe")
            self.assertEqual([], check([jar], report, entries))
            self.assertEqual([], check([jar], report, entries + " (4.1.1.4)"))
            self.assertIn("not listed", check([jar], report, host)[0])
            other = report.replace("org.apache.ratis", "org.example")
            self.assertIn("no packaged JAR", check([jar], other, entries.replace("org.apache.ratis", "org.example"))[0])
            self.assertIn("4.1.1.4", check([jar], report, entries + " (1.0)")[0])
            self.assertIn("org.example:stale", check([jar], report, entries + "\norg.example:stale")[0])

    def test_android_annotations_require_matching_metadata(self):
        report = "(Apache License) Ratis (org.apache.ratis:ratis-thirdparty-misc:1.1.2 - no url defined)"
        entries = "org.apache.ratis:ratis-thirdparty-misc\ncom.google.android:annotations"
        with tempfile.TemporaryDirectory() as tmp:
            jar = Path(tmp) / "ratis-thirdparty-misc-1.1.2.jar"
            with ZipFile(jar, "w") as archive:
                archive.writestr("android/annotation/TargetApi.class", b"\xca\xfe\xba\xbe")
            self.assertIn("no packaged JAR: com.google.android:annotations", check([jar], report, entries)[0])
            with ZipFile(jar, "a") as archive:
                archive.writestr("META-INF/maven/com.google.android/annotations/pom.properties",
                                 "groupId=org.jetbrains\nartifactId=annotations\nversion=13.0\n")
            self.assertIn("no packaged JAR: com.google.android:annotations", check([jar], report, entries)[0])

    def test_classifiers(self):
        report = """(Apache License) jffi (com.github.jnr:jffi:1.4.3 - no url defined)
                    (Apache License) ORC Core (org.apache.orc:orc-core:1.9.9 - no url defined)"""
        jars = ["jffi-1.4.3-native.jar", "orc-core-1.9.9-nohive.jar"]
        self.assertEqual([], check(jars, report, "com.github.jnr:jffi\norg.apache.orc:orc-core"))

    def test_empty_inputs(self):
        with self.assertRaisesRegex(ValueError, "No packaged JARs"):
            check([], REPORT, "")
        with self.assertRaisesRegex(ValueError, "No Maven coordinates"):
            check(["lib-1.2.jar"], "", "org.example:lib")


@unittest.skipUnless(shutil.which("bash"), "requires bash")
class TestDependencyScripts(unittest.TestCase):
    """Exercise the license to dependency handoff without Maven or a build."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.checks = Path("hadoop-ozone/dev-support/checks")
        repo = Path(__file__).resolve().parents[2]
        for name in ("license.sh", "dependency.sh", "license.exceptions", "_post_process.sh"):
            path = self.checks / name
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(repo / path, self.root / path)
        cli = Path("dev-support/ci/dependency.py")
        (self.root / cli).parent.mkdir(parents=True)
        shutil.copyfile(repo / cli, self.root / cli)
        lib = self.root / "dist/share/ozone/lib"
        lib.mkdir(parents=True)
        (lib / "lib-1.2.jar").touch()
        (self.root / "dist/LICENSE.txt").write_text("org.example:lib\n", encoding="utf-8")
        self.source = self.root / "input report.txt"
        self.source.write_text(REPORT, encoding="utf-8")
        self.published = self.root / "target/license/THIRD-PARTY.txt"
        self.rejected = REPORT.replace("(MIT)", "(Unknown license)")

    def run_check(self, script, *args, code=0, **env):
        settings = dict(os.environ)
        for key in ("OUTPUT_DIR", "LICENSE_REPORT_DIR", "ITERATIONS", "BASH_ENV", "CI"):
            settings.pop(key, None)
        settings.update(OZONE_DIST_DIR="dist", **env)
        result = subprocess.run(["bash", (self.checks / script).as_posix(), *args],
                                cwd=self.root, env=settings, text=True, capture_output=True, timeout=30)
        self.assertEqual(code, result.returncode, result.stdout + result.stderr)
        return result.stderr

    def test_failed_recheck_invalidates_previous_report(self):
        self.run_check("license.sh", self.source.name)
        self.run_check("dependency.sh")
        self.source.write_text(self.rejected, encoding="utf-8")
        self.run_check("license.sh", self.source.name, code=1)
        self.assertFalse(self.published.exists())
        error = self.run_check("dependency.sh", code=1)
        self.assertIn("license.sh first", error)
        self.assertEqual(error, (self.root / "target/dependency/summary.txt").read_text(encoding="utf-8"))
        self.source.write_text(REPORT, encoding="utf-8")
        self.run_check("license.sh", self.source.name)
        self.run_check("dependency.sh", CI="true")

    def test_in_place_failure_preserves_input_but_blocks_use(self):
        self.published.parent.mkdir(parents=True)
        self.published.write_text(self.rejected, encoding="utf-8")
        path = self.published.relative_to(self.root).as_posix()
        self.run_check("license.sh", path, code=1)
        self.assertEqual(self.rejected, self.published.read_text(encoding="utf-8"))
        self.assertIn("license.sh first", self.run_check("dependency.sh", code=1))
        self.published.write_text(REPORT, encoding="utf-8")
        self.run_check("license.sh", path)
        self.run_check("dependency.sh")

    def test_shared_output_dir_never_falls_back_to_default(self):
        custom = "target/custom report"
        self.run_check("license.sh", self.source.name)
        self.assertIn(custom, self.run_check("dependency.sh", OUTPUT_DIR=custom, code=1))
        self.run_check("license.sh", self.source.name, OUTPUT_DIR=custom)
        self.published.write_text("invalid\n", encoding="utf-8")
        self.run_check("dependency.sh", OUTPUT_DIR=custom, CI="true")
        self.source.write_text(self.rejected, encoding="utf-8")
        self.run_check("license.sh", self.source.name, OUTPUT_DIR=custom, code=1)
        error = self.run_check("dependency.sh", OUTPUT_DIR=custom, code=1)
        report = self.root / custom / "dependency-summary.txt"
        self.assertEqual(error, report.read_text(encoding="utf-8"))
        self.assertIn("Unknown license", (self.root / custom / "summary.txt").read_text(encoding="utf-8"))

    def test_separate_dependency_report_dir(self):
        self.run_check("license.sh", self.source.name, OUTPUT_DIR="license report")
        self.run_check("dependency.sh", LICENSE_REPORT_DIR="license report", OUTPUT_DIR="dependency report")
        self.assertEqual(b"", (self.root / "dependency report/summary.txt").read_bytes())

    def test_generation_failure_invalidates_previous_report(self):
        self.run_check("license.sh", self.source.name)
        wrapper = self.root / "mvnw"
        wrapper.write_bytes(b"#!/usr/bin/env bash\nexit 17\n")
        wrapper.chmod(0o755)
        self.run_check("license.sh", code=17)
        self.assertFalse(self.published.exists())
        self.assertIn("license.sh first", self.run_check("dependency.sh", CI="true", code=1))

    def test_interrupted_copy_is_not_consumed(self):
        # Leave a readable but incomplete report. Its lone entry would pass this fixture.
        stub = self.root / "interrupt-copy.sh"
        stub.write_bytes(b'cp() { grep "(MIT)" "${@: -2:1}" > "${@: -1}"; return 18; }\n')
        self.run_check("license.sh", self.source.name, BASH_ENV=stub.name, code=18)
        self.assertIn("org.example:lib", self.published.read_text(encoding="utf-8"))
        self.assertIn("license.sh first", self.run_check("dependency.sh", code=1))
        self.run_check("license.sh", self.source.name)
        self.assertEqual(self.source.read_bytes(), self.published.read_bytes())
        self.run_check("dependency.sh")
