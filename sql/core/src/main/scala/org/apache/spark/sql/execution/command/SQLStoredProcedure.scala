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

import java.util

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow, SQLProcedureCallContext}
import org.apache.spark.sql.catalyst.analysis.{ScalarProcedureArg, SuppliedLocalScopeRegistry, SuppliedVariableRegistry}
import org.apache.spark.sql.catalyst.catalog.StoredProcedure
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{CompoundBody, LocalRelation}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter, UnboundProcedure}
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.scripting.SqlScriptingExecution
import org.apache.spark.sql.types.StructType

/** Executable SQL procedure, reconstructed from its session-catalog definition. */
case class SQLStoredProcedure(
    ident: FunctionIdentifier,
    inputParam: Option[StructType],
    codeLiteral: String,
    comment: Option[String],
    deterministic: Option[Boolean],
    properties: Map[String, String],
    owner: Option[String] = None,
    createTimeMs: Long = System.currentTimeMillis)
    extends StoredProcedure with BoundProcedure with UnboundProcedure {

  override def copyWithNewName(name: FunctionIdentifier): SQLStoredProcedure = copy(ident = name)
  override def returnType: StructType = StructType(Nil)
  override def parameters(): Array[ProcedureParameter] = inputParameters.toArray
  override def isDeterministic: Boolean = deterministic.getOrElse(false)
  override def bind(inputType: StructType): BoundProcedure = this

  override def call(input: InternalRow): util.Iterator[Scan] = {
    val session = SparkSession.getActiveSession.get
    val params = parameters()
    val inputRow = input.asInstanceOf[GenericInternalRow]
    if (inputRow.numFields != params.length) {
      throw SparkException.internalError("Input args implementation does not match input params")
    }
    val values = params.zipWithIndex.map { case (param, index) =>
      val arg = inputRow.values(index).asInstanceOf[ScalarProcedureArg]
      SQLStoredProcedureVariableDefinition(
        Identifier.of(Array(ident.funcName), param.name()), "NULL",
        Literal(arg.value, param.dataType()), param.mode())
    }.toSeq
    val result = SQLProcedureCallContext.withCall(ident) {
      val body = session.sessionState.sqlParser.parsePlan(codeLiteral) match {
        case compound: CompoundBody => compound
        case other => throw SparkException.internalError(
          s"Expected a SQL procedure body, but got ${other.nodeName}")
      }
      // Each call has a separate scripting context, but keeps the caller's session state.
      SuppliedVariableRegistry.withoutLocals {
        SuppliedLocalScopeRegistry.withoutVariables {
          SqlScriptingExecution.executeSqlProcedure(
            session.asInstanceOf[org.apache.spark.sql.classic.SparkSession], body, values)
        }
      }
    }
    result match {
      case relation: LocalRelation if relation.output.nonEmpty =>
        Iterator(SQLStoredProcedureResult(relation.schema, relation.data.toArray): Scan).asJava
      case _: LocalRelation => Iterator.empty.asJava
      case other => throw SparkException.internalError(
        s"Unexpected SQL procedure result: ${other.nodeName}")
    }
  }
}

object SQLStoredProcedure {
  def fromStoredProcedure(procedure: StoredProcedure): SQLStoredProcedure = {
    SQLStoredProcedure(procedure.ident, procedure.inputParam, procedure.codeLiteral,
      procedure.comment, procedure.deterministic, procedure.properties, procedure.owner,
      procedure.createTimeMs)
  }
}

case class SQLStoredProcedureVariableDefinition(
    identifier: Identifier,
    defaultValueSQL: String,
    currentValue: Literal,
    paramType: ProcedureParameter.Mode)

case class SQLStoredProcedureResult(readSchema: StructType, rows: Array[InternalRow])
    extends LocalScan
