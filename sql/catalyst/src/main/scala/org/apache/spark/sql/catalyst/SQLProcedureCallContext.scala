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

package org.apache.spark.sql.catalyst

import org.apache.spark.SparkException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.LexicalThreadLocal

/** Tracks calls across the separate scripting executions of nested SQL procedures. */
private[sql] object SQLProcedureCallContext extends LexicalThreadLocal[Int] {
  def withCall[T](name: FunctionIdentifier)(f: => T): T = {
    val depth = get().getOrElse(0) + 1
    val configured = SQLConf.get.getConf(SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT)
    val limit = if (configured <= 0) 64 else math.min(configured, 64)
    if (depth > limit) {
      throw new SparkException(
        errorClass = "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED",
        messageParameters = Map(
          "procedureName" -> name.funcName,
          "limit" -> limit.toString),
        cause = null)
    }
    createHandle(Some(depth)).runWith(f)
  }
}
