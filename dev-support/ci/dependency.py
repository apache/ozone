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
"""Compare the binary LICENSE.txt with the JARs shipped in Ozone."""

import os
import re
import sys
from collections import defaultdict
from pathlib import Path
from zipfile import BadZipFile, ZipFile


COORDINATE = r"[\w.+-]+:[\w.+-]+"
DEPENDENCY = re.compile(rf"\(({COORDINATE}):([^\s:()]+) - ")
ENTRY = re.compile(rf"({COORDINATE})(?: \(([\w.+-]+)(?:, MIT-0)?\))?")
BUNDLED = re.compile(rf"\S+ \(bundled in ({COORDINATE})\)")

# THIRD-PARTY.txt omits classifiers. Only accept the variants shipped by Ozone.
CLASSIFIERS = {"com.github.jnr:jffi": "native", "org.apache.orc:orc-core": "nohive"}


def jar_index(report):
    # license:aggregate-add-third-party lists all modules, including test dependencies.
    index = defaultdict(set)
    for line in report.splitlines():
        match = DEPENDENCY.search(line)
        if match:
            coordinate, version = match.groups()
            artifact = coordinate.split(":")[1]
            index[f"{artifact}-{version}.jar"].add((coordinate, version))
            if coordinate in CLASSIFIERS:
                index[f"{artifact}-{version}-{CLASSIFIERS[coordinate]}.jar"].add((coordinate, version))
    if not index:
        raise ValueError("No Maven coordinates found in THIRD-PARTY.txt")
    return index


def android_annotations_version(jar):
    # Ratis shades Android annotations, so there is no standalone JAR in the distribution.
    with ZipFile(jar) as archive:
        try:
            metadata = archive.read("META-INF/maven/com.google.android/annotations/pom.properties")
            with archive.open("android/annotation/TargetApi.class") as target:
                if target.read(4) != b"\xca\xfe\xba\xbe":
                    return None
        except KeyError:
            return None

    properties = dict(re.findall(r"^(groupId|artifactId|version)=([\w.+-]+)\r?$", metadata.decode("iso-8859-1"), re.M))
    if properties.get("groupId") == "com.google.android" and properties.get("artifactId") == "annotations":
        return properties.get("version")
    return None


def check(jars, report, license_text):
    if not jars:
        raise ValueError("No packaged JARs found in share/ozone/lib")
    index = jar_index(report)
    errors = []
    packaged = defaultdict(set)
    for jar in sorted(jars):
        name = Path(jar).name
        matches = index.get(name)
        if not matches:
            errors.append(f"No match in THIRD-PARTY.txt for {name}")
        elif len(matches) > 1:
            errors.append(f"Ambiguous match in THIRD-PARTY.txt for {name}: {sorted(matches)}")
        else:
            coordinate, version = next(iter(matches))
            if not coordinate.startswith("org.apache.ozone:"):
                packaged[coordinate].add(version)
            if coordinate == "org.apache.ratis:ratis-thirdparty-misc":
                embedded = android_annotations_version(jar)
                if embedded:
                    packaged["com.google.android:annotations"].add(embedded)

    listed = defaultdict(set)
    for line in license_text.splitlines():
        line = line.strip()
        bundled = BUNDLED.fullmatch(line)
        entry = ENTRY.fullmatch(line)
        if bundled:
            if bundled[1] not in packaged:
                errors.append(f"Missing bundled dependency host for {line}")
        elif entry:
            listed[entry[1]].add(entry[2])
        elif re.match(r"[\w.+-]+:(?![/\s])", line):
            errors.append(f"Invalid LICENSE.txt entry: {line}")

    for coordinate, versions in sorted(packaged.items()):
        if coordinate not in listed:
            errors.append(f"Packaged JAR not listed in LICENSE.txt: {coordinate}")
        elif None not in listed[coordinate]:
            for version in sorted(versions - listed[coordinate]):
                errors.append(f"Version not listed in LICENSE.txt: {coordinate}:{version}")
    for coordinate, versions in sorted(listed.items()):
        if coordinate not in packaged:
            errors.append(f"LICENSE.txt entry has no packaged JAR: {coordinate}")
        else:
            for version in sorted(versions - {None} - packaged[coordinate]):
                errors.append(f"LICENSE.txt version has no packaged JAR: {coordinate}:{version}")
    return errors


def main(report):
    if "OZONE_DIST_DIR" in os.environ:
        dist = Path(os.environ["OZONE_DIST_DIR"])
    else:
        root = Path("hadoop-ozone/dist/target")
        dirs = [path for path in root.glob("ozone-[0-9]*") if path.is_dir()]
        if len(dirs) != 1:
            raise ValueError(f"Expected one Ozone distribution under {root}, found {len(dirs)}")
        dist = dirs[0]

    jars = [jar for jar in (dist / "share/ozone/lib").rglob("*.jar") if jar.is_file()]
    errors = check(jars, report.read_text(encoding="utf-8"), (dist / "LICENSE.txt").read_text(encoding="utf-8"))
    if errors:
        print(*errors, sep="\n")
        print("Check the distribution and update hadoop-ozone/dist/src/main/license/bin/LICENSE.txt if needed.")
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(Path(sys.argv[1])))
    except (BadZipFile, OSError, ValueError) as error:
        sys.exit(str(error))
