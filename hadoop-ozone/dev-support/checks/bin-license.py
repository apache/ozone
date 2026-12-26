#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile


COORDINATE = re.compile(r"[A-Za-z0-9_.+-]+:[A-Za-z0-9_.+-]+")
VERSIONED_COORDINATE = re.compile(
    r"(" + COORDINATE.pattern + r") \(([0-9]+(?:\.[0-9]+)*)(?:, MIT-0)?\)"
)
JAR_NAME = re.compile(r"[A-Za-z0-9_.+-]+\.jar")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as jar:
        for chunk in iter(lambda: jar.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def repository_coordinate(path, repository):
    parts = path.relative_to(repository).parts
    if len(parts) < 4:
        return None
    group = ".".join(parts[:-3])
    artifact = parts[-3]
    return f"{group}:{artifact}" if group else None


def local_name(element):
    return element.tag.rsplit("}", 1)[-1]


def element_text(parent, name):
    return next((child.text.strip() for child in parent if local_name(child) == name and child.text), "")


def reactor_jars(root, needed_names):
    for current, dirs, files in os.walk(root):
        dirs[:] = [name for name in dirs if name not in {".git", "target", "node_modules"}]
        if "pom.xml" not in files:
            continue
        pom = Path(current) / "pom.xml"
        try:
            project = ElementTree.parse(pom).getroot()
        except ElementTree.ParseError as error:
            raise ValueError(f"Unable to parse reactor POM {pom}: {error}") from error
        group = element_text(project, "groupId")
        artifact = element_text(project, "artifactId")
        parent = next((child for child in project if local_name(child) == "parent"), None)
        if not group and parent is not None:
            group = element_text(parent, "groupId")
        if not group or not artifact:
            continue
        target = pom.parent / "target"
        for name in needed_names:
            candidate = target / name
            if candidate.is_file():
                yield f"{group}:{artifact}", candidate


def build_index(distribution, repository, reactor_root, output):
    jar_dir = distribution / "share/ozone/lib"
    if not (distribution / "LICENSE.txt").is_file() or not jar_dir.is_dir():
        raise ValueError(f"Expected LICENSE.txt and share/ozone/lib under {distribution}")
    if not repository.is_dir():
        raise ValueError(f"Maven repository does not exist: {repository}")

    packaged = sorted(jar_dir.rglob("*.jar"))
    if not packaged:
        raise ValueError(f"No packaged JARs found under {jar_dir}")

    needed_names = {jar.name for jar in packaged}
    repository_jars = {}
    for candidate in repository.rglob("*.jar"):
        if candidate.name in needed_names:
            repository_jars.setdefault(candidate.name, []).append(candidate)
    reactor_matches = {}
    if reactor_root is not None:
        for coordinate, candidate in reactor_jars(reactor_root, needed_names):
            reactor_matches.setdefault(candidate.name, []).append((coordinate, candidate))

    entries = {}
    errors = []
    for jar in packaged:
        relative = jar.relative_to(distribution).as_posix()
        digest = sha256(jar)
        matches = set()
        match_paths = []
        candidates = [
            (repository_coordinate(candidate, repository), candidate)
            for candidate in repository_jars.get(jar.name, [])
        ]
        candidates.extend(reactor_matches.get(jar.name, []))
        for coordinate, candidate in candidates:
            if coordinate and sha256(candidate) == digest:
                matches.add(coordinate)
                match_paths.append((coordinate, candidate))
        if len(matches) != 1:
            if not matches:
                errors.append(f"No Maven-repository or reactor JAR matches by name and SHA-256: {relative}")
            else:
                details = ", ".join(f"{coordinate} ({path})" for coordinate, path in match_paths)
                errors.append(f"Ambiguous Maven coordinates for packaged file {relative}: {details}")
            continue
        entries[relative] = {"sha256": digest, "coordinate": matches.pop()}

    if errors:
        raise ValueError("\n".join(errors))
    output.write_text(json.dumps({"version": 1, "jars": entries}, indent=2) + "\n")
    print(f"Indexed {len(entries)} packaged JARs using {repository}")


def read_license(distribution):
    coordinates = set()
    versions = {}
    jar_names = set()
    for line in (distribution / "LICENSE.txt").read_text().splitlines():
        stripped = line.strip()
        if COORDINATE.fullmatch(stripped):
            coordinates.add(stripped)
        else:
            versioned = VERSIONED_COORDINATE.fullmatch(stripped)
            if versioned:
                versions.setdefault(versioned.group(1), set()).add(versioned.group(2))
            else:
                bundled = re.fullmatch(r"\S+\s+\(bundled in (" + COORDINATE.pattern + r")\)", stripped)
                if bundled:
                    coordinates.add(bundled.group(1))
        if JAR_NAME.fullmatch(stripped):
            jar_names.add(stripped)
    return coordinates, versions, jar_names


def properties(text):
    values = {}
    for line in text.splitlines():
        if not line.strip() or line.lstrip().startswith(("#", "!")):
            continue
        match = re.match(r"^\s*([^:=\s]+)\s*(?:=|:|\s)\s*(.*?)\s*$", line)
        if match:
            values[match.group(1)] = match.group(2)
    return values


def singular_artifact(artifact):
    if artifact.endswith("ies"):
        return artifact[:-3] + "y"
    if artifact.endswith("s") and not artifact.endswith("ss"):
        return artifact[:-1]
    return artifact


def package_prefixes(group, artifact):
    group_path = group.replace(".", "/")
    group_tail = group_path.rsplit("/", 1)[-1]
    artifacts = {artifact, singular_artifact(artifact)}
    return {
        f"{base}/{name.replace('.', '/')}/"
        for base in {group_path, group_tail}
        for name in artifacts
    }


def embedded_package_evidence(jar, wanted_coordinates):
    try:
        with ZipFile(jar) as archive:
            metadata = {}
            members = archive.infolist()
            for entry in members:
                parts = entry.filename.split("/")
                if len(parts) < 5 or parts[:2] != ["META-INF", "maven"] or parts[-1] != "pom.properties":
                    continue
                group = ".".join(parts[2:-2])
                artifact = parts[-2]
                coordinate = f"{group}:{artifact}"
                if coordinate not in wanted_coordinates:
                    continue
                values = properties(archive.read(entry).decode("ISO-8859-1"))
                version = values.get("version", "")
                if (values.get("groupId") != group or values.get("artifactId") != artifact or
                        not re.fullmatch(r"[A-Za-z0-9_.+-]+", version)):
                    continue
                metadata.setdefault(coordinate, set()).add(version)

            prefixes = {
                coordinate: package_prefixes(*coordinate.split(":", 1))
                for coordinate in metadata
            }
            if not prefixes:
                return {}
            evidence = {}
            for entry in members:
                name = entry.filename
                if not name.endswith(".class") or entry.file_size < 24:
                    continue
                matching = [
                    coordinate for coordinate, package_paths in prefixes.items()
                    if any(name.startswith(prefix) for prefix in package_paths)
                ]
                if not matching:
                    continue
                with archive.open(entry) as class_file:
                    if class_file.read(4) != b"\xca\xfe\xba\xbe":
                        continue
                for coordinate in matching:
                    versions = metadata[coordinate]
                    if len(versions) == 1:
                        evidence.setdefault(coordinate, (next(iter(versions)), name))
            return evidence
    except (BadZipFile, OSError, UnicodeDecodeError):
        return {}


def check(distribution, index_path, report):
    jar_dir = distribution / "share/ozone/lib"
    if not (distribution / "LICENSE.txt").is_file() or not jar_dir.is_dir():
        raise ValueError(f"Expected LICENSE.txt and share/ozone/lib under {distribution}")
    index = json.loads(index_path.read_text())
    if index.get("version") != 1 or not isinstance(index.get("jars"), dict):
        raise ValueError(f"Unsupported or malformed JAR identity index: {index_path}")

    packaged = sorted(jar_dir.rglob("*.jar"))
    if not packaged:
        raise ValueError(f"No packaged JARs found under {jar_dir}")
    entries = index["jars"]
    package_coordinates = {}
    errors = []
    seen = set()
    verified_jars = []
    for jar in packaged:
        relative = jar.relative_to(distribution).as_posix()
        seen.add(relative)
        entry = entries.get(relative)
        if not isinstance(entry, dict) or not isinstance(entry.get("coordinate"), str):
            errors.append(f"Packaged JAR is missing from identity index: {relative}")
            continue
        digest = sha256(jar)
        if digest != entry.get("sha256"):
            errors.append(f"Packaged JAR SHA-256 does not match identity index: {relative}")
            continue
        package_coordinates.setdefault(entry["coordinate"], []).append(relative)
        verified_jars.append((jar, relative))

    for relative in sorted(set(entries) - seen):
        errors.append(f"Identity index contains a JAR not in the package: {relative}")

    license_coordinates, license_versions, license_jars = read_license(distribution)
    # Ozone JARs are identity-checked above, but bin/LICENSE.txt lists third-party components.
    third_party = {
        coordinate: paths for coordinate, paths in package_coordinates.items()
        if coordinate.split(":", 1)[0] != "org.apache.ozone"
    }
    listed_coordinates = license_coordinates | set(license_versions)
    unlisted = sorted(set(third_party) - listed_coordinates)
    embedded_evidence = []
    unresolved = license_coordinates - set(third_party)
    for jar, relative in verified_jars:
        if not unresolved:
            break
        evidence = embedded_package_evidence(jar, unresolved)
        for coordinate, (version, class_name) in evidence.items():
            unresolved.discard(coordinate)
            embedded_evidence.append((coordinate, relative, version, class_name))
    missing = sorted(unresolved)
    jar_files = {jar.name for jar in packaged}
    missing_files = sorted(license_jars - jar_files)
    version_unlisted = []
    version_missing = []
    for coordinate, versions in license_versions.items():
        artifact = coordinate.split(":", 1)[1]
        paths = third_party.get(coordinate, [])
        actual_names = {Path(path).name for path in paths}
        expected_names = {f"{artifact}-{version}.jar" for version in versions}
        if coordinate not in license_coordinates:
            version_unlisted.extend(
                (coordinate, path) for path in paths if Path(path).name not in expected_names
            )
        version_missing.extend(
            (coordinate, name) for name in sorted(expected_names - actual_names)
        )
    lines = []
    failed = bool(errors or unlisted or missing or missing_files or version_unlisted or version_missing)
    if failed:
        lines.append("Packaged JARs and LICENSE.txt entries do not match:")
        for coordinate in unlisted:
            for path in third_party[coordinate]:
                lines.append(f"  JAR is not listed in LICENSE.txt: {coordinate} ({path})")
        lines.extend(f"  LICENSE.txt entry has no packaged JAR: {coordinate}" for coordinate in missing)
        lines.extend(f"  LICENSE.txt entry has no packaged JAR: {name}" for name in missing_files)
        lines.extend(
            f"  JAR version is not listed in LICENSE.txt: {coordinate} ({path})"
            for coordinate, path in version_unlisted
        )
        lines.extend(
            f"  LICENSE.txt version has no packaged JAR: {coordinate} ({name})"
            for coordinate, name in version_missing
        )
        lines.extend(f"  {error}" for error in errors)
    else:
        lines.append(f"All {len(packaged)} packaged JARs have verified identities; "
                     "third-party identities match LICENSE.txt.")
    lines.extend(
        f"LICENSE entry provided by {jar} via embedded {coordinate} {version}: {class_name}"
        for coordinate, jar, version, class_name in embedded_evidence
    )

    report.write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return int(failed)


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    index_parser = subparsers.add_parser("index")
    index_parser.add_argument("--distribution", type=Path, required=True)
    index_parser.add_argument("--repository", type=Path, required=True)
    index_parser.add_argument("--reactor-root", type=Path)
    index_parser.add_argument("--output", type=Path, required=True)
    check_parser = subparsers.add_parser("check")
    check_parser.add_argument("--distribution", type=Path, required=True)
    check_parser.add_argument("--index", type=Path, required=True)
    check_parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "index":
            build_index(args.distribution, args.repository, args.reactor_root, args.output)
            return 0
        return check(args.distribution, args.index, args.report)
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        if args.command == "check":
            args.report.write_text(f"{error}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
