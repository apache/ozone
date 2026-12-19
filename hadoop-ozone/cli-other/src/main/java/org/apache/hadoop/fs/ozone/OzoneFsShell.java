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

package org.apache.hadoop.fs.ozone;

import com.google.common.annotations.VisibleForTesting;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FsShell;
import org.apache.hadoop.fs.shell.CommandFactory;
import org.apache.hadoop.fs.shell.FsCommand;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.util.ToolRunner;

/** Provide command line access to a Ozone FileSystem. */
@InterfaceAudience.Private
public class OzoneFsShell extends FsShell {

  private static final String OZONE_USAGE_PREFIX = "Usage: ozone fs [generic options]";

  private static final Set<String> GENERIC_OPTIONS_WITH_VALUE = new HashSet<>(Arrays.asList(
      "-conf", "-D", "-fs", "-jt", "-files", "-libjars", "-archives", "-tokenCacheFile"));

  /**
   * Default ctor with no configuration.  Be sure to invoke
   * {@link #setConf(Configuration)} with a valid configuration prior
   * to running commands.
   */
  public OzoneFsShell() {
    this(null);
  }

  /**
   * Construct a OzoneFsShell with the given configuration.
   *
   * Commands can be executed via {@link #run(String[])}
   * @param conf the hadoop configuration
   */
  public OzoneFsShell(OzoneConfiguration conf) {
    super(conf);
  }

  @Override
  protected void registerCommands(CommandFactory factory) {
    // TODO: DFSAdmin subclasses FsShell so need to protect the command
    // registration.  This class should morph into a base class for
    // commands, and then this method can be abstract
    if (this.getClass().equals(OzoneFsShell.class)) {
      factory.registerCommands(FsCommand.class);
      // ozone delete rm command registration supersedes fs delete
      factory.registerCommands(OzoneFsDelete.class);
    }
  }

  @Override
  protected String getUsagePrefix() {
    return OZONE_USAGE_PREFIX;
  }

  /**
   * Main entry point to execute fs commands.
   *
   * @param argv the command and its arguments
   * @throws Exception upon error
   */
  public static void main(String[] argv) throws Exception {
    OzoneFsShell shell = newShellInstance();
    OzoneConfiguration conf = new OzoneConfiguration();
    int res = TracingUtil.execute("FsShell", commandName(argv), conf, () -> {
      TracingUtil.addAttributesToCurrentSpan("cli.args", commandArgs(argv));
      conf.setQuietMode(false);
      shell.setConf(conf);
      return shell.execute(argv);
    });

    System.exit(res);
  }

  private int execute(String[] argv) throws Exception {
    try {
      return ToolRunner.run(this, argv);
    } finally {
      close();
    }
  }

  // TODO: this should be abstract in a base class
  protected static OzoneFsShell newShellInstance() {
    return new OzoneFsShell();
  }

  /** @return the FsShell command, for example {@code ozone fs -put}, without the generic options and arguments. */
  static String commandName(String[] argv) {
    final int index = commandIndex(argv);
    return index < argv.length ? "ozone fs " + argv[index] : "ozone fs";
  }

  /** @return the arguments of the FsShell command; the generic options before it can hold credentials. */
  static String commandArgs(String[] argv) {
    final int index = commandIndex(argv) + 1;
    return index < argv.length ? String.join(" ", Arrays.copyOfRange(argv, index, argv.length)) : "";
  }

  /** @return the index of the FsShell command, after the generic options and their values. */
  private static int commandIndex(String[] argv) {
    int index = 0;
    while (index < argv.length) {
      if (GENERIC_OPTIONS_WITH_VALUE.contains(argv[index])) {
        index += 2;
      } else if (argv[index].startsWith("-D")) {
        index++;
      } else {
        break;
      }
    }
    return Math.min(index, argv.length);
  }

  // for testing purposes, ensure that ozone specific
  // added fs commands are visible
  @VisibleForTesting
  public CommandFactory getCommandFactory() {
    return commandFactory;
  }
}
