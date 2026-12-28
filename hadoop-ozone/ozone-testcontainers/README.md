<!--
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

# Ozone Testcontainers module

A Testcontainers module so JVM projects can start a single-node Ozone with S3 Gateway from their integration tests the same way they use the MinIO / LocalStack modules. Motivated by the container-based test-framework interest (e.g. Trino) raised on [HDDS-14893](https://issues.apache.org/jira/browse/HDDS-14893).

## Status

**Incubating, not yet released.** The API may change in a future release.

## Usage

Add `org.apache.ozone:ozone-testcontainers` as a test dependency, then:

```java
try (OzoneContainer ozone = new OzoneContainer(DockerImageName.parse("apache/ozone:2.2.1-all-in-one"))) {
  ozone.start();
  try (S3Client s3 = S3Client.builder()
      .endpointOverride(URI.create(ozone.getS3Endpoint()))
      .credentialsProvider(StaticCredentialsProvider.create(
          AwsBasicCredentials.create(ozone.getAccessKey(), ozone.getSecretKey())))
      .region(Region.of(ozone.getRegion()))
      .forcePathStyle(true)
      .build()) {
    // ...
  }
}
```

Choose an explicit version of the all-in-one quickstart image ([HDDS-14452](https://issues.apache.org/jira/browse/HDDS-14452)). The image version is independent of the `ozone-testcontainers` dependency version. The image must run a non-secure Ozone cluster with S3 Gateway on port 9878 and provide the `ozone admin safemode wait` command. See the `OzoneContainer` javadoc for credentials and readiness behavior.

To use OzoneClient or `ofs://` as well, call `withOzoneClientAccess()` before `start()`:

```java
OzoneConfiguration conf = new OzoneConfiguration();
ozone.getConfiguration().forEach(conf::set);
try (OzoneClient client = OzoneClientFactory.getRpcClient(conf);
     FileSystem fs = FileSystem.newInstance(URI.create("ofs://" + ozone.getOmEndpoint() + "/"), conf)) {
  // ...
}
```

`getConfiguration()` sets the OM address and a single replica, because the container runs one datanode and `ofs://` writes otherwise ask for three. The datanode uses free host ports, so several containers can run at once, but the client must run on the Docker host itself, not in another container.

## Known limitations

- Use path-style requests (`forcePathStyle(true)` in AWS SDK v2). S3 Gateway in the image is not configured for virtual-hosted-style requests and reads them as path-style, so they fail (CreateBucket returns a bare 405 Method Not Allowed) or act on the wrong bucket.
- `OZONE-SITE.XML_*` environment variables make the container exit on startup, because the image's entrypoint cannot overwrite the bundled `/etc/hadoop/ozone-site.xml`.
- The container runs all Ozone services, so give it 4-6 GB of memory ([HDDS-14452](https://issues.apache.org/jira/browse/HDDS-14452)).
- The first write after `start()` can be slow, about 10-15 seconds with `2.2.1-all-in-one`, while the first Ratis pipeline elects its leader ([HDDS-17334](https://issues.apache.org/jira/browse/HDDS-17334)). Later writes are fast.
- With images older than 2.3, `withOzoneClientAccess()` makes OM stop listening on `localhost`. Inside the container, HttpFS then cannot reach OM, and `ozone fs` needs `ofs://omservice/` instead of the default `ofs://localhost/`. `ozone sh` still works.

## Run

```
mvn -pl :ozone-testcontainers test
```

The smoke tests need a running Docker daemon and are skipped without one.

## Notes

- An image based on `ozone local run` (available since [HDDS-15087](https://issues.apache.org/jira/browse/HDDS-15087)) could replace the all-in-one image in a follow-up.
