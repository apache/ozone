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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Locale;
import java.util.Properties;
import java.util.ResourceBundle;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.ContainerLaunchException;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Kerberos resources owned by a single secure Ozone test container. */
final class OzoneKerberos implements AutoCloseable {
  private static final String RESOURCES = "org/apache/ozone/testcontainers/";
  private static final String CONF_DIR = "/etc/ozone-secure";
  private static final String KEYTAB = "/etc/security/keytabs/ozone.keytab";
  private static final String CREDENTIALS = "/etc/security/keytabs/s3.properties";
  private static final String KDC_IMAGE = ResourceBundle.getBundle("org.apache.ozone.testcontainers.kerberos",
      Locale.ROOT).getString("kdc.image");

  private final Network privateNetwork = Network.newNetwork();
  private final GenericContainer<?> kdc = new GenericContainer<>(DockerImageName.parse(KDC_IMAGE))
      .withCommand("bash", "-ec", String.join("\n",
          "for name in scm/localhost om/localhost dn/localhost s3g/localhost recon/localhost httpfs/localhost testuser",
          "do",
          "  kadmin.local -q \"addprinc -randkey $name@EXAMPLE.COM\"",
          "  kadmin.local -q \"ktadd -norandkey -k /ozone.keytab $name@EXAMPLE.COM\"",
          "done",
          "exec krb5kdc -n"))
      .waitingFor(Wait.forHealthcheck());

  private byte[] keytab;
  private Properties credentials;

  OzoneKerberos(OzoneContainer ozone) {
    for (String site : Arrays.asList("core-site.xml", "ozone-site.xml")) {
      ozone.withCopyToContainer(MountableFile.forClasspathResource(RESOURCES + site, 0644), CONF_DIR + "/" + site);
    }
    // Prepend the overlay for both the image's start script and CLI commands run via docker exec.
    ozone.withEnv("OZONE_CLASSPATH", CONF_DIR)
        .withEnv("OZONE_USER_CLASSPATH_FIRST", "true")
        .withEnv("OZONE_HTTPFS_OPTS", "-Dhttpfs.hadoop.authentication.type=kerberos"
            + " -Dhttpfs.hadoop.authentication.kerberos.principal=httpfs/localhost@EXAMPLE.COM"
            + " -Dhttpfs.hadoop.authentication.kerberos.keytab=" + KEYTAB)
        .withCopyToContainer(Transferable.of(krb5Conf(kdc.getNetworkAliases().get(0))), "/etc/krb5.conf")
        .withCopyToContainer(new Transferable() {
          @Override
          public long getSize() {
            return keytab.length;
          }

          @Override
          public byte[] getBytes() {
            return keytab;
          }
        }, KEYTAB);
  }

  private static String krb5Conf(String host) {
    return "[libdefaults]\n default_realm = EXAMPLE.COM\n dns_canonicalize_hostname = false\n rdns = false\n"
        + "[realms]\n EXAMPLE.COM = {\n  kdc = " + host + "\n }\n";
  }

  void start(OzoneContainer ozone) {
    String[] command = {"bash", "-ec", "kinit -kt " + KEYTAB + " om/localhost@EXAMPLE.COM; exec start-all-services.sh"};
    if (ozone.getCommandParts().length != 0 && !Arrays.equals(command, ozone.getCommandParts())) {
      throw new IllegalStateException("Kerberos requires the Ozone startup command");
    }
    ozone.withCommand(command);
    if (ozone.getNetworkMode() != null) {
      throw new IllegalStateException("Kerberos requires a Testcontainers network. Use withNetwork instead.");
    }
    if (ozone.getNetwork() == null) {
      ozone.withNetwork(privateNetwork);
    }
    kdc.withNetwork(ozone.getNetwork()).start();
    keytab = kdc.copyFileFromContainer("/ozone.keytab", input -> {
      ByteArrayOutputStream data = new ByteArrayOutputStream();
      byte[] buffer = new byte[4096];
      int n;
      while ((n = input.read(buffer)) != -1) {
        data.write(buffer, 0, n);
      }
      return data.toByteArray();
    });
  }

  void clearKeytab() {
    if (keytab != null) {
      Arrays.fill(keytab, (byte) 0);
      keytab = null;
    }
  }

  void createS3Credentials(OzoneContainer ozone) {
    execute(ozone, "grant access to the S3 volume", "timeout", "60", "ozone", "sh", "volume", "addacl",
        "/s3v", "-a", "user:testuser:rwl");
    execute(ozone, "log in as the S3 user", "kinit", "-kt", KEYTAB, "testuser@EXAMPLE.COM");
    // Testcontainers logs exec output at TRACE. Read the secret from a private file instead.
    execute(ozone, "obtain S3 credentials", "bash", "-ec", "umask 077; timeout 60 ozone s3 getsecret > " + CREDENTIALS);
    Properties issued = ozone.copyFileFromContainer(CREDENTIALS, OzoneKerberos::readCredentials);
    execute(ozone, "remove the S3 credentials file", "rm", "-f", CREDENTIALS);
    credentials = issued;
  }

  private static void execute(OzoneContainer ozone, String action, String... command) {
    try {
      ExecResult result = ozone.execInContainer(command);
      if (result.getExitCode() != 0) {
        throw new ContainerLaunchException("Failed to " + action + " (exit code " + result.getExitCode()
            + "). " + result.getStderr());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ContainerLaunchException("Interrupted while trying to " + action, e);
    } catch (IOException e) {
      throw new ContainerLaunchException("Failed to " + action, e);
    }
  }

  static Properties readCredentials(InputStream input) throws IOException {
    Properties result = new Properties();
    result.load(input);
    if (result.getProperty("awsAccessKey", "").isEmpty() || result.getProperty("awsSecret", "").isEmpty()) {
      throw new ContainerLaunchException("Incomplete credentials returned by ozone s3 getsecret");
    }
    return result;
  }

  String getAccessKey() {
    return credentials().getProperty("awsAccessKey");
  }

  String getSecretKey() {
    return credentials().getProperty("awsSecret");
  }

  private Properties credentials() {
    if (credentials == null) {
      throw new IllegalStateException("Start the secure Ozone container before requesting S3 credentials");
    }
    return credentials;
  }

  @Override
  public void close() {
    credentials = null;
    try {
      kdc.stop();
    } finally {
      privateNetwork.close();
    }
  }
}
