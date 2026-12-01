/*
 * Copyright 2016 Spotify AB.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.spotify.ratatool.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, File}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import com.google.api.services.bigquery.model.TableRow

import com.spotify.ratatool.Schemas
import com.spotify.ratatool.scalacheck._
import org.scalacheck.Gen
import scala.jdk.CollectionConverters._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TableRowJsonIOTest extends AnyFlatSpec with Matchers {

  /**
   * Reduce bounds of the float from [[org.scalacheck.Arbitrary.arbFloat]] to avoid floating point
   * precision errors with `.toString()`
   */
  private def floatGen = Gen.choose[Float](0.0f, 1.0f)

  private val schema = Schemas.tableSchema
  private val data = Gen
    .listOfN(
      100,
      tableRowOf(schema)
        .amend(
          Gen.oneOf(
            Gen.const(null),
            floatGen
          )
        )(_.getRecord("nullable_fields").set("float_field"))
        .amend(floatGen)(_.getRecord("required_fields").set("float_field"))
        .amend(
          Gen
            .nonEmptyListOf(floatGen)
            .map(_.asJava)
        )(_.getRecord("repeated_fields").set("float_field"))
    )
    .sample
    .get

  "TableRowJsonIO" should "work with stream" in {
    val out = new ByteArrayOutputStream()
    TableRowJsonIO.writeToOutputStream(data, out)
    val in = new ByteArrayInputStream(out.toByteArray)
    val result = TableRowJsonIO.readFromInputStream(in).toList.map(_.toString)
    result should equal(data.map(_.toString))
  }

  it should "work with file" in {
    val file = File.createTempFile("ratatool-", ".json")
    file.deleteOnExit()
    TableRowJsonIO.writeToFile(data, file)
    val result = TableRowJsonIO.readFromFile(file).toList.map(_.toString)
    result should equal(data.map(_.toString))
  }

  private val city = "Montr\u00e9al"
  private val cityRow = new TableRow().set("city", city)
  private val cityJson = s"""{"city":"$city"}"""

  it should "write and read UTF-8 with a stream" in {
    val out = new ByteArrayOutputStream()
    TableRowJsonIO.writeToOutputStream(List(cityRow), out)
    new String(out.toByteArray, UTF_8).stripLineEnd should equal(cityJson)

    val in = new ByteArrayInputStream(cityJson.getBytes(UTF_8))
    TableRowJsonIO.readFromInputStream(in).toList should equal(List(cityRow))
  }

  it should "write and read UTF-8 with a file" in {
    val file = File.createTempFile("ratatool-", ".json")
    file.deleteOnExit()
    TableRowJsonIO.writeToFile(List(cityRow), file)
    new String(Files.readAllBytes(file.toPath), UTF_8).stripLineEnd should equal(cityJson)

    Files.write(file.toPath, cityJson.getBytes(UTF_8))
    TableRowJsonIO.readFromFile(file).toList should equal(List(cityRow))
  }

}
