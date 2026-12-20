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

package org.apache.hadoop.hdds.conf;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.Filer;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedOptions;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.ElementFilter;
import javax.tools.Diagnostic.Kind;
import javax.tools.FileObject;
import javax.tools.StandardLocation;

/**
 * Annotation processor to generate config fragments from Config annotations.
 */
@SupportedAnnotationTypes("org.apache.hadoop.hdds.conf.ConfigGroup")
@SupportedOptions("artifactId")
@SupportedSourceVersion(SourceVersion.RELEASE_8)
public class ConfigFileGenerator extends AbstractProcessor {

  private static final String OUTPUT_FILE_NAME = "ozone-default-generated.xml";
  private static final String OUTPUT_FILE_POSTFIX = "-default.xml";
  private static final String TEST_OUTPUT_FILE_POSTFIX = "-test-default.xml";
  private static final String TEST_OUTPUT_DIR = "test-classes";

  @Override
  public boolean process(Set<? extends TypeElement> annotations,
      RoundEnvironment roundEnv) {
    if (roundEnv.processingOver()) {
      return false;
    }

    Filer filer = processingEnv.getFiler();

    try {

      //load existing generated config (if exists)
      boolean resourceExists = true;
      ConfigFileAppender appender = new ConfigFileAppender();
      String currentArtifactId = processingEnv.getOptions().get("artifactId");
      String outputFileName;
      if (currentArtifactId == null || currentArtifactId.isEmpty()) {
        outputFileName = OUTPUT_FILE_NAME;
      } else {
        outputFileName = currentArtifactId + (isTestOutput(filer) ? TEST_OUTPUT_FILE_POSTFIX : OUTPUT_FILE_POSTFIX);
      }
      try (InputStream input = filer
          .getResource(StandardLocation.CLASS_OUTPUT, "",
              outputFileName).openInputStream()) {
        appender.load(input);
      } catch (FileNotFoundException | NoSuchFileException ex) {
        appender.init();
        resourceExists = false;
      }

      // The order of annotated elements depends on the order of source files passed to the compiler.
      // Sort them to make the generated file reproducible.
      List<TypeElement> configurationObjects =
          new ArrayList<>(ElementFilter.typesIn(roundEnv.getElementsAnnotatedWith(ConfigGroup.class)));
      configurationObjects.sort(Comparator.comparing(type -> type.getQualifiedName().toString()));
      for (TypeElement configurationObject : configurationObjects) {
        ConfigGroup configGroupAnnotation =
            configurationObject.getAnnotation(ConfigGroup.class);

        writeConfigAnnotations(configGroupAnnotation, appender, configurationObject);
      }

      if (!resourceExists) {
        FileObject resource = filer
            .createResource(StandardLocation.CLASS_OUTPUT, "",
                outputFileName);

        try (Writer writer = new OutputStreamWriter(
            resource.openOutputStream(), StandardCharsets.UTF_8)) {
          appender.write(writer);
        }
      }

    } catch (IOException e) {
      processingEnv.getMessager().printMessage(Kind.ERROR,
          "Can't generate the config file from annotation: " + e);
    }
    return false;
  }

  /**
   * Test sources are compiled into {@value #TEST_OUTPUT_DIR}, which tests of dependent modules put on the
   * classpath together with the main output. A test fragment must not share the name of the main one,
   * or whichever comes first on the classpath hides the other.
   */
  private static boolean isTestOutput(Filer filer) throws IOException {
    URI uri = filer.getResource(StandardLocation.CLASS_OUTPUT, "", OUTPUT_FILE_NAME).toUri();
    if (!"file".equals(uri.getScheme())) {
      return false;
    }
    File dir = new File(uri).getParentFile();
    return dir != null && TEST_OUTPUT_DIR.equals(dir.getName());
  }

  private void writeConfigAnnotations(ConfigGroup configGroup, ConfigFileAppender appender, TypeElement typeElement) {
    // Collect the key of every @Config field in the class and its superclass chain and fail the
    // compilation on a duplicated key, including keys inherited from @Config superclasses.
    Map<String, String> keyToField = new HashMap<>();
    for (TypeElement clazz = typeElement; clazz != null; clazz = superclassOf(clazz)) {
      for (Element element : clazz.getEnclosedElements()) {
        if (element.getKind() != ElementKind.FIELD || element.getAnnotation(Config.class) == null) {
          continue;
        }
        Config configAnnotation = element.getAnnotation(Config.class);
        String key = configAnnotation.key();
        String field = clazz.getSimpleName() + "#" + element.getSimpleName();
        String previousField = keyToField.put(key, field);
        if (previousField != null) {
          processingEnv.getMessager().printMessage(Kind.ERROR,
              "Duplicated config key '" + key + "': " + previousField + " and " + field, element);
        }

        if (clazz != typeElement) {
          // Fields of superclasses are validated here but written by their own @ConfigGroup class,
          // keeping the generated file unchanged.
          continue;
        }

        String prefix = configGroup.prefix() + ".";
        if (!key.startsWith(prefix)) {
          processingEnv.getMessager().printMessage(Kind.ERROR, prefix + " is not a prefix of " + key, typeElement);
        }

        appender.addConfig(key, configAnnotation.defaultValue(), configAnnotation.description(),
            configAnnotation.tags());
      }
    }
  }

  private TypeElement superclassOf(TypeElement typeElement) {
    TypeMirror superclass = typeElement.getSuperclass();
    switch (superclass.getKind()) {
    case NONE:
    case ERROR:
      return null;
    default:
      Element element = processingEnv.getTypeUtils().asElement(superclass);
      if (element instanceof TypeElement
          && !"java.lang.Object".equals(((TypeElement) element).getQualifiedName().toString())) {
        return (TypeElement) element;
      }
      return null;
    }
  }

}
