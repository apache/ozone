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

package org.apache.hadoop.security_;

import static org.apache.hadoop.security_.SaslMechanismFactory.HADOOP_SECURITY_SASL_MECHANISM_DEFAULT;
import static org.apache.hadoop.security_.SaslMechanismFactory.HADOOP_SECURITY_SASL_MECHANISM_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.SaslRpcServer.AuthMethod;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link SaslMechanismFactory}.
 */
class TestSaslMechanismFactory {

  private static final String MECHANISM = "SCRAM-SHA-256";

  @BeforeEach
  void noEnvironmentOverride() {
    assumeTrue(System.getenv("HADOOP_SASL_MECHANISM") == null, "HADOOP_SASL_MECHANISM is set");
  }

  @Test
  void mechanismFromGivenConfiguration() {
    Configuration conf = new Configuration(false);
    conf.set(HADOOP_SECURITY_SASL_MECHANISM_KEY, MECHANISM);

    assertEquals(MECHANISM, SaslMechanismFactory.getMechanismName(AuthMethod.TOKEN, conf));
    assertEquals(MECHANISM, SaslMechanismFactory.getMechanismName(AuthMethod.DIGEST, conf));
    assertEquals("GSSAPI", SaslMechanismFactory.getMechanismName(AuthMethod.KERBEROS, conf));
    // the value shared by the JVM is not affected by a caller's configuration
    assertEquals(HADOOP_SECURITY_SASL_MECHANISM_DEFAULT, SaslMechanismFactory.getMechanism());
  }

  @Test
  void defaultWhenNotConfigured() {
    assertEquals(HADOOP_SECURITY_SASL_MECHANISM_DEFAULT,
        SaslMechanismFactory.getMechanismName(AuthMethod.TOKEN, new Configuration(false)));
  }

  @Test
  void environmentVariableWins() {
    Configuration conf = new Configuration(false);
    conf.set(HADOOP_SECURITY_SASL_MECHANISM_KEY, MECHANISM);

    assertEquals("PLAIN", SaslMechanismFactory.resolve("PLAIN", conf));
    assertEquals(MECHANISM, SaslMechanismFactory.resolve(null, conf));
  }
}
