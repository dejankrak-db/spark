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

package org.apache.spark.sql.execution.command

import org.apache.spark.SparkConf
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLStoredProcedureWithCursorsSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  Seq("OPEN", "FETCH", "CLOSE").foreach { operation =>
    test(s"caller cursor is not visible to $operation inside a procedure") {
      withSQLConf(
          SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
          SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        val statement = operation match {
          case "OPEN" => "OPEN cur;"
          case "FETCH" => "DECLARE x INT; FETCH cur INTO x;"
          case "CLOSE" => "CLOSE cur;"
        }
        sql(s"CREATE PROCEDURE cursor_proc() BEGIN $statement END")
        try {
          val open = if (operation == "OPEN") "" else "OPEN cur;"
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"BEGIN DECLARE cur CURSOR FOR SELECT 1 AS val; $open CALL cursor_proc(); END")
            },
            condition = "CURSOR_NOT_FOUND",
            parameters = Map("cursorName" -> "`cur`"))
        } finally {
          sql("DROP PROCEDURE IF EXISTS cursor_proc")
        }
      }
    }
  }
}
