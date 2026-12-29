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
