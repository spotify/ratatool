/*
 * Copyright 2026 Spotify AB.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.spotify.ratatool.scalacheck

import com.spotify.ratatool.avro.specific.{RequiredNestedRecord, TestRecord}
import org.apache.avro.util.ClassSecurityValidator
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class AvroClassTrustTest extends AnyFlatSpec with Matchers {

  AvroClassTrust.install()

  "AvroClassTrust" should "trust avro-generated classes" in {
    noException should be thrownBy ClassSecurityValidator.validate(classOf[TestRecord])
    noException should be thrownBy ClassSecurityValidator.validate(classOf[RequiredNestedRecord])
  }

  it should "still reject classes that aren't avro-generated" in {
    a[SecurityException] should be thrownBy ClassSecurityValidator.validate(classOf[java.io.File])
  }

  it should "be safe to install more than once" in {
    AvroClassTrust.install()
    noException should be thrownBy ClassSecurityValidator.validate(classOf[TestRecord])
  }
}
