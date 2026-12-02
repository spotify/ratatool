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

import org.slf4j.{Logger, LoggerFactory}

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import scala.util.{Failure, Success, Try}

/**
 * Avro 1.12.1+ checks every class it loads by name against `ClassSecurityValidator`, and 1.12.2
 * rejects classes outside `org.apache.avro.SERIALIZABLE_PACKAGES`, avro-generated ones included.
 * The generators load specific record classes by name, so without this they fail with
 * `SecurityException: Forbidden <class>`.
 *
 * [[install]] extends the global validator to also trust classes annotated `@AvroGenerated`. Other
 * classes are still checked by the validator previously in place. It mirrors Scio's
 * `AvroClassTrust`, which only runs once a `ScioContext` is created, so plain unit tests don't get
 * it.
 *
 * Avro is accessed by reflection, so this is a no-op on versions without `ClassSecurityValidator`
 * (1.11.3 and earlier).
 */
private[scalacheck] object AvroClassTrust {

  private lazy val logger: Logger = LoggerFactory.getLogger(getClass)

  private val ValidatorClass = "org.apache.avro.util.ClassSecurityValidator"
  private val PredicateClass = "org.apache.avro.util.ClassSecurityValidator$ClassSecurityPredicate"
  private val AvroGenerated = "org.apache.avro.specific.AvroGenerated"

  /** Installs the extended validator once per JVM. */
  def install(): Unit = installed

  private lazy val installed: Unit = Try(Class.forName(ValidatorClass)) match {
    case Failure(_)         => () // avro without ClassSecurityValidator: nothing to do
    case Success(validator) =>
      Try {
        val predicateCls = Class.forName(PredicateClass)
        val annotation =
          Class.forName(AvroGenerated).asInstanceOf[Class[_ <: java.lang.annotation.Annotation]]
        val previous = validator.getMethod("getGlobal").invoke(null)
        val isTrusted = predicateCls.getMethod("isTrusted", classOf[Class[_]])

        val handler = new InvocationHandler {
          override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
            method.getName match {
              case "isTrusted" =>
                val cls = args(0).asInstanceOf[Class[_]]
                java.lang.Boolean.valueOf(
                  cls.isAnnotationPresent(annotation) ||
                    isTrusted.invoke(previous, cls).asInstanceOf[java.lang.Boolean]
                )
              case "toString" => s"AvroGeneratedTrust($previous)"
              case "hashCode" => Integer.valueOf(System.identityHashCode(proxy))
              case "equals"   => java.lang.Boolean.valueOf(proxy eq args(0))
              case _          => // e.g. forbiddenClass: keep the previous validator's behaviour
                try method.invoke(previous, (if (args == null) Array.empty[AnyRef] else args): _*)
                catch { case e: InvocationTargetException => throw e.getCause }
            }
        }

        val predicate =
          Proxy.newProxyInstance(predicateCls.getClassLoader, Array(predicateCls), handler)
        validator.getMethod("setGlobal", predicateCls).invoke(null, predicate)
      } match {
        case Success(_) => ()
        case Failure(e) =>
          logger.warn("Could not trust @AvroGenerated classes in avro's ClassSecurityValidator", e)
      }
  }
}
