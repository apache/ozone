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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.hdds.annotation.InterfaceStability;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;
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

  private static final String OM_ADDRESS_KEY = "ozone.om.address";
  private static final String CLIENT_ACCESS_CONF_DIR = "/etc/ozone-testcontainers";

  private static final String ACCESS_KEY = "testuser";
  private static final String SECRET_KEY = "testsecret";
  private static final String REGION = "us-east-1";

  private boolean clientAccess;

  public OzoneContainer(DockerImageName image) {
    super(image);
    withExposedPorts(S3G_PORT);
    waitingFor(new OzoneWaitStrategy().withStartupTimeout(Duration.ofMinutes(4)));
  }

  /**
   * Lets OzoneClient and {@code ofs://} on the Docker host reach OM and the datanode; configure them with
   * {@link #getConfiguration()}. Clients connect to the address the datanode registered, 127.0.0.1 and its own ports,
   * so the datanode listens on three free host ports picked by this method, and the client must run on the Docker host
   * itself, not in another container.
   */
  public OzoneContainer withOzoneClientAccess() {
    if (clientAccess) {
      return this;
    }
    int[] datanodePorts = findFreePorts();
    clientAccess = true;
    addExposedPort(OM_PORT);
    for (int port : datanodePorts) {
      addFixedExposedPort(port, port);
    }
    // The image binds OM to localhost, which is unreachable through a mapped port. OM 2.3 and later rejects a wildcard
    // address, but its bind host keeps localhost working inside the container.
    String ozoneSite = "<configuration xmlns:xi=\"http://www.w3.org/2001/XInclude\">"
        + "<xi:include href=\"/etc/hadoop/ozone-site.xml\"/>"
        + property(OM_ADDRESS_KEY + ".omservice.om1", "${env.HOSTNAME}")
        + property("ozone.om.bind.host.omservice.om1", "0.0.0.0")
        + property(OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT, datanodePorts[0])
        + property(OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_PORT, datanodePorts[1])
        + property(OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATASTREAM_PORT, datanodePorts[2])
        + "</configuration>";
    withCopyToContainer(Transferable.of(ozoneSite), CLIENT_ACCESS_CONF_DIR + "/ozone-site.xml");
    // Goes ahead of the image's files. OZONE_CONF_DIR must stay, because it also holds the log4j configuration.
    return withEnv("OZONE_CLASSPATH", CLIENT_ACCESS_CONF_DIR).withEnv("OZONE_USER_CLASSPATH_FIRST", "yes");
  }

  /** Every instance with client access has other datanode ports, so it can never find a container to reuse. */
  @Override
  protected boolean canBeReused() {
    return !clientAccess && super.canBeReused();
  }

  private static String property(String name, Object value) {
    return "<property><name>" + name + "</name><value>" + value + "</value></property>";
  }

  private static int[] findFreePorts() {
    try (ServerSocket first = new ServerSocket(0); ServerSocket second = new ServerSocket(0);
         ServerSocket third = new ServerSocket(0)) {
      return new int[] {first.getLocalPort(), second.getLocalPort(), third.getLocalPort()};
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to find free ports for the datanode", e);
    }
  }

  /**
   * Requires {@link #withOzoneClientAccess()} and a started container.
   *
   * @return client properties to set on an {@code OzoneConfiguration} or Hadoop {@code Configuration}: the OM address,
   *     and a single replica because the container runs one datanode
   */
  public Map<String, String> getConfiguration() {
    Map<String, String> configuration = new HashMap<>();
    configuration.put(OM_ADDRESS_KEY, getOmEndpoint());
    // OzoneClient can prefer the application's OM service ID or node list over the container's address.
    configuration.put("ozone.om.service.ids", "");
    configuration.put("ozone.om.nodes", "");
    configuration.put(OzoneConfigKeys.OZONE_REPLICATION_TYPE, "RATIS");
    configuration.put(OzoneConfigKeys.OZONE_REPLICATION, "1");
    return configuration;
  }

  /**
   * Requires {@link #withOzoneClientAccess()} and a started container.
   *
   * @return OM RPC address reachable from the host, e.g. localhost:32774, to use in {@code ofs://localhost:32774/}
   */
  public String getOmEndpoint() {
    String host = getHost();
    if (host.contains(":") && !host.startsWith("[")) {
      host = "[" + host + "]";
    }
    return host + ":" + getMappedPort(OM_PORT);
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
