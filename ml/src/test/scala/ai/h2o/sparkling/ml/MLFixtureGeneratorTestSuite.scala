/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.h2o.sparkling.ml

import java.io.{File, FileOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

import org.apache.commons.io.FileUtils
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class MLFixtureGeneratorTestSuite extends AnyFunSuite {

  private val Markers = Map("home directory" -> "/home/someone", "host name" -> "build-host-7")

  private def withDirectory(test: File => Unit): Unit = {
    val root = Files.createTempDirectory("ml-fixtures").toFile
    try test(root)
    finally FileUtils.deleteDirectory(root)
  }

  private def write(file: File, text: String): Unit = {
    file.getParentFile.mkdirs()
    FileUtils.writeStringToFile(file, text, StandardCharsets.UTF_8)
  }

  private def writeZip(file: File, entry: String, text: String): Unit = {
    val zip = new ZipOutputStream(new FileOutputStream(file))
    try {
      zip.putNextEntry(new ZipEntry(entry))
      zip.write(text.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    } finally zip.close()
  }

  test("machineDataIn finds markers in plain files and inside compressed zip entries, and names them") {
    withDirectory { root =>
      write(new File(root, "a/metadata/part-00000"), """{"jvm_args":"-Duser.dir=/home/someone/sw"}""")
      writeZip(new File(root, "a/mojo_model"), "experimental/modelDetails.json", """{"node":"build-host-7"}""")
      write(new File(root, "a/schema.json"), """{"type":"struct"}""")

      assert(
        MLFixtureGenerator.machineDataIn(root, Markers) ==
          Seq(s"$root/a/metadata/part-00000: home directory", s"$root/a/mojo_model: host name"))
    }
  }

  test("machineDataIn skips checksum files and reports nothing for clean fixtures") {
    withDirectory { root =>
      write(new File(root, "a/.part-00000.crc"), "/home/someone")
      write(new File(root, "a/part-00000"), "clean")

      assert(MLFixtureGenerator.machineDataIn(root, Markers).isEmpty)
    }
  }
}
