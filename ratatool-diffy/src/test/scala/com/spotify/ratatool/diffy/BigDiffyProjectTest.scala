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

package com.spotify.ratatool.diffy

import com.spotify.scio.ContextAndArgs
import com.spotify.scio.bigquery.client.BigQuery
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions
import org.apache.beam.sdk.options.PipelineOptionsFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class BigDiffyProjectTest extends AnyFlatSpec with Matchers {
  "BigDiffy" should "use the pipeline project for BigQuery schema lookups" in {
    val (sc, _) = ContextAndArgs(Array("--project=pipeline-project"))
    val default = BigQuery("default-project")
    BigDiffy.schemaClient(sc.options, default).client.project shouldBe "pipeline-project"
  }

  it should "preserve the default client when no pipeline project is configured" in {
    val options = PipelineOptionsFactory.create().as(classOf[GcpOptions])
    options.setProject("")
    val default = BigQuery("default-project")
    BigDiffy.schemaClient(options, default) shouldBe default
  }
}
