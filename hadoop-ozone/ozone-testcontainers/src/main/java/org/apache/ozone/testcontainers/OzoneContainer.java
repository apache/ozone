/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ozone.testcontainers;

import java.time.Duration;
import org.apache.hadoop.hdds.annotation.InterfaceStability;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Testcontainers wrapper for a single-node Ozone with S3 Gateway, so JVM
 * integration tests can start Ozone the way they use the MinIO or LocalStack
 * modules. Wraps the all-in-one quickstart image,
 * which runs SCM, OM, datanode, S3 Gateway, Recon and HttpFS in one container
 * and exposes S3G on 9878.
 *
 * <p>Credentials: in non-secure mode S3G does not verify request signatures, so any secret / region is
 * accepted. The access key is still passed to OM as the Ozone user name, so it decides the owner of the
 * buckets and keys a test creates. {@link #getAccessKey()} / {@link #getSecretKey()} / {@link #getRegion()}
 * provide a consistent set for the caller to sign requests with.
 *
 * <p>Readiness: the container waits for the S3 Gateway port, then retries {@code ozone admin safemode wait}
 * until SCM leaves safe mode. The startup timeout defaults to four minutes and can be changed with
 * {@link #withStartupTimeout(Duration)}.
 *
 * <p>Only the S3 Gateway is reachable by default. Call {@link #withOzoneClientAccess()} to also use OzoneClient
 * or {@code ofs://}.
 */
@InterfaceStability.Evolving
public class OzoneContainer extends GenericContainer<OzoneContainer> {

  public static final int S3G_PORT = 9878;
  public static final int OM_PORT = 9862;

  private static final int DATANODE_RATIS_PORT = 9858;
  private static final int DATANODE_IPC_PORT = 9859;

  /**
   * The image binds OM to localhost, which is unreachable through a mapped port. The bundled configuration is owned by
   * root, so start the services with an edited copy.
   */
  private static final String START_WITH_REACHABLE_OM = "mkdir -p /tmp/conf && cp /etc/hadoop/* /tmp/conf/"
      + " && sed -i '/<name>ozone.om.address.omservice.om1</{n;s/localhost/0.0.0.0/}' /tmp/conf/ozone-site.xml"
      + " && OZONE_CONF_DIR=/tmp/conf exec start-all-services.sh";

  private static final String ACCESS_KEY = "testuser";
  private static final String SECRET_KEY = "testsecret";
  private static final String REGION = "us-east-1";

  public OzoneContainer(DockerImageName image) {
    super(image);
    withExposedPorts(S3G_PORT);
    waitingFor(new OzoneWaitStrategy().withStartupTimeout(Duration.ofMinutes(4)));
  }

  /**
   * Lets OzoneClient and {@code ofs://} on the Docker host reach OM and the datanode. The datanode is registered as
   * 127.0.0.1 with its own ports, so ports 9858 and 9859 must be free on the host, only one such container can run at a
   * time, and Docker must run on the same host as the client.
   */
  public OzoneContainer withOzoneClientAccess() {
    addExposedPort(OM_PORT);
    addFixedExposedPort(DATANODE_RATIS_PORT, DATANODE_RATIS_PORT);
    addFixedExposedPort(DATANODE_IPC_PORT, DATANODE_IPC_PORT);
    return withCommand("bash", "-c", START_WITH_REACHABLE_OM);
  }

  /**
   * Requires {@link #withOzoneClientAccess()}.
   *
   * @return OM RPC address reachable from the host, e.g. localhost:32774, to use as {@code ozone.om.address}
   *     or in {@code ofs://localhost:32774/}
   */
  public String getOmEndpoint() {
    return getHost() + ":" + getMappedPort(OM_PORT);
  }

  /** @return S3 Gateway endpoint reachable from the host, e.g. http://localhost:32773 */
  public String getS3Endpoint() {
    return "http://" + getHost() + ":" + getMappedPort(S3G_PORT);
  }

  public String getAccessKey() {
    return ACCESS_KEY;
  }

  public String getSecretKey() {
    return SECRET_KEY;
  }

  public String getRegion() {
    return REGION;
  }

}
