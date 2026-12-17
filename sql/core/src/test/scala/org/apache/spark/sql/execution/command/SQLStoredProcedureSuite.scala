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
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.ResolvedIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogFunction, LanguageSQL, StoredProcedure, StoredProcedureArg, StoredProcedureDefinition}
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.Utils

class SQLStoredProcedureSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")
    .set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
    .set(SQLConf.PATH_ENABLED.key, "false")
    .set(SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME.key, "false")

  private val ident = FunctionIdentifier("ddl_proc", Some("default"))

  test("create, replace and drop without resolving the procedure body") {
    val catalog = spark.sessionState.catalog
    try {
      val beforeCreation = System.currentTimeMillis()
      sql("CREATE PROCEDURE ddl_proc(IN a INT, OUT b STRING) " +
        "COMMENT 'procedure' LANGUAGE SQL SQL SECURITY INVOKER " +
        "BEGIN SELECT * FROM missing_table; END")
      val afterCreation = System.currentTimeMillis()
      val created = catalog.getProcedure(ident)
      assert(created.owner.contains(Utils.getCurrentUserName()))
      assert(created.createTimeMs >= beforeCreation && created.createTimeMs <= afterCreation)
      assert(created.codeLiteral.contains("missing_table"))
      assert(created.comment.contains("procedure"))
      assert(created.getSQLConfigs.isEmpty)
      assert(created.inputParam.get.fields.map(StoredProcedureArg.unapply(_).get._4.get.toString)
        .toSeq == Seq("IN", "OUT"))
      val duplicate = intercept[AnalysisException] {
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      }
      assert(duplicate.getCondition == "ROUTINE_ALREADY_EXISTS")
      sql("CREATE PROCEDURE IF NOT EXISTS ddl_proc() BEGIN SELECT 2; END")
      assert(catalog.getProcedure(ident).codeLiteral == created.codeLiteral)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        intercept[AnalysisException] {
          sql("CREATE OR REPLACE PROCEDURE ddl_proc(a INT, A INT) BEGIN SELECT 1; END")
        }
      }
      assert(catalog.getProcedure(ident).codeLiteral == created.codeLiteral)
      sql("CREATE OR REPLACE PROCEDURE ddl_proc() BEGIN SELECT 3; END")
      assert(catalog.getProcedure(ident).codeLiteral == "BEGIN SELECT 3; END")
      sql("DROP PROCEDURE ddl_proc")
      assert(!catalog.procedureExists(ident))
      assert(intercept[AnalysisException] {
        sql("DROP PROCEDURE ddl_proc")
      }.getCondition == "ROUTINE_NOT_FOUND")
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("unnamed procedure result columns have stable names") {
    try {
      sql("CREATE PROCEDURE ddl_proc(a INT) BEGIN SELECT a + 1; END")
      val first = sql("CALL ddl_proc(1)").schema
      val second = sql("CALL ddl_proc(2)").schema
      assert(first == second)
      assert(first.fieldNames.toSeq == Seq("(a + 1)"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("OUT procedure result columns have stable names") {
    sql("DECLARE VARIABLE result_out INT DEFAULT 0")
    try {
      sql("CREATE PROCEDURE ddl_proc(OUT value INT) BEGIN SET value = 1; SELECT value + 1; END")
      val first = sql("CALL ddl_proc(result_out)").schema
      sql("SET VAR result_out = 42")
      val second = sql("CALL ddl_proc(result_out)").schema
      assert(first == second)
      assert(first.fieldNames.toSeq == Seq("(value + 1)"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS result_out")
    }
  }

  test("procedure result names do not expose session variable values") {
    sql("DECLARE VARIABLE result_var INT DEFAULT 1")
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT result_var + 1; END")
      val first = sql("CALL ddl_proc()").schema
      sql("SET VAR result_var = 2")
      val second = sql("CALL ddl_proc()").schema
      assert(first == second)
      assert(first.fieldNames.toSeq == Seq("(result_var + 1)"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP TEMPORARY VARIABLE IF EXISTS result_var")
    }
  }

  test("unassigned OUT is null and INOUT starts from the caller") {
    try {
      sql("CREATE PROCEDURE ddl_proc(IN x INT, OUT y INT, OUT z INT, INOUT acc INT) " +
        "BEGIN SET y = x * 2; SET acc = acc + y; END")
      val definition = spark.sessionState.catalog.getProcedure(ident)
      val executable = SQLStoredProcedure.fromStoredProcedure(definition)
      assert(executable.returnType == definition.returnType)
      assert(executable.returnType.fieldNames.toSeq == Seq("y", "z", "acc"))
      checkAnswer(sql("""BEGIN
          |  DECLARE y INT;
          |  DECLARE z INT DEFAULT 10;
          |  DECLARE acc INT DEFAULT 3;
          |  CALL ddl_proc(2, y, z, acc);
          |  SELECT y, z, acc;
          |END""".stripMargin), Row(4, null, 7))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("OUT parameters with optional IN arguments") {
    try {
      sql("CREATE PROCEDURE ddl_proc(IN x INT, OUT z INT, IN y INT DEFAULT 3) " +
        "BEGIN SET z = x + y; END")
      checkAnswer(sql("""BEGIN
          |  DECLARE result INT;
          |  CALL ddl_proc(1, result, 2);
          |  SELECT result;
          |END""".stripMargin), Row(3))
      checkAnswer(sql("""BEGIN
          |  DECLARE result INT;
          |  CALL ddl_proc(1, z => result);
          |  SELECT result;
          |END""".stripMargin), Row(4))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("nested procedures write OUT and INOUT through each caller") {
    try {
      sql("""CREATE PROCEDURE inner_proc(IN x INT, OUT y INT, INOUT z INT) BEGIN
          |  SET y = x * 2;
          |  SET z = z + y;
          |END""".stripMargin)
      sql("""CREATE PROCEDURE ddl_proc(IN x INT, OUT y INT, INOUT z INT) BEGIN
          |  CALL inner_proc(x, y, z);
          |  SET y = y + 1;
          |  CALL inner_proc(x + 1, y, z);
          |END""".stripMargin)
      checkAnswer(sql("""BEGIN
          |  DECLARE a INT DEFAULT 4;
          |  DECLARE b INT;
          |  DECLARE acc INT DEFAULT 10;
          |  CALL ddl_proc(a, b, acc);
          |  SELECT a, b, acc;
          |END""".stripMargin), Row(4, 10, 28))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP PROCEDURE IF EXISTS inner_proc")
    }
  }

  test("an empty compound body is a valid routine") {
    try {
      sql("CREATE PROCEDURE ddl_proc() LANGUAGE SQL SQL SECURITY INVOKER AS BEGIN END")
      assert(spark.sessionState.catalog.getProcedure(ident).codeLiteral == "BEGIN END")
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("functions and procedures cannot replace or drop each other") {
    val catalog = spark.sessionState.catalog
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(!catalog.functionExists(ident))
      intercept[AnalysisException] { sql("DROP FUNCTION ddl_proc") }
      sql("DROP FUNCTION IF EXISTS ddl_proc")
      assert(catalog.procedureExists(ident))
      assert(intercept[AnalysisException] {
        sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x")
      }.getCondition == "ROUTINE_KIND_CONFLICT")
      sql("DROP PROCEDURE ddl_proc")
      sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x")
      for (prefix <- Seq("CREATE", "CREATE OR REPLACE", "CREATE PROCEDURE IF NOT EXISTS")) {
        val statement = if (prefix.endsWith("EXISTS")) s"$prefix ddl_proc()" else {
          s"$prefix PROCEDURE ddl_proc()"
        }
        assert(intercept[AnalysisException] {
          sql(s"$statement BEGIN SELECT 1; END")
        }.getCondition == "ROUTINE_KIND_CONFLICT")
      }
      intercept[AnalysisException] { sql("DROP PROCEDURE ddl_proc") }
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      assert(catalog.functionExists(ident))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP FUNCTION IF EXISTS ddl_proc")
    }
  }

  test("a stale function registry cannot drop a procedure") {
    val other = spark.newSession()
    try {
      sql("CREATE FUNCTION ddl_proc(x INT) RETURNS INT RETURN x + 1")
      assert(other.sql("SELECT default.ddl_proc(1)").collect().head.getInt(0) == 2)
      sql("DROP FUNCTION ddl_proc")
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(other.sessionState.catalog.isRegisteredFunction(ident))
      intercept[AnalysisException] { other.sql("DROP FUNCTION ddl_proc") }
      other.sql("DROP FUNCTION IF EXISTS ddl_proc")
      assert(spark.sessionState.catalog.procedureExists(ident))
      intercept[AnalysisException] { other.sql("REFRESH FUNCTION ddl_proc") }
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      sql("DROP FUNCTION IF EXISTS ddl_proc")
    }
  }

  test("procedure parameters and defaults are validated") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false", SQLConf.ANSI_ENABLED.key -> "true") {
      val invalid = Seq(
        "a INT, A STRING",
        "a INT DEFAULT 1, b INT",
        "a INT DEFAULT unknown",
        "a INT DEFAULT (SELECT 1)",
        "a INT DEFAULT array(1)")
      invalid.foreach { params =>
        intercept[AnalysisException] {
          sql(s"CREATE PROCEDURE ddl_proc($params) BEGIN SELECT 1; END")
        }
      }
      try {
        sql("CREATE PROCEDURE ddl_proc(a INT DEFAULT 1 + 2) BEGIN SELECT 1; END")
        val field = spark.sessionState.catalog.getProcedure(ident).inputParam.get.head
        assert(StoredProcedureArg.unapply(field).get._5.contains("1 + 2"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS ddl_proc")
      }
    }
  }

  test("procedure names use the current namespace and reject non-session catalogs") {
    withSQLConf("spark.sql.catalog.procedure_testcat" -> classOf[InMemoryTableCatalog].getName) {
      sql("CREATE NAMESPACE procedure_ns")
      try {
        sql("USE procedure_ns")
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
        assert(spark.sessionState.catalog.procedureExists(
          FunctionIdentifier("ddl_proc", Some("procedure_ns"))))
        sql("DROP PROCEDURE spark_catalog.procedure_ns.ddl_proc")
        for (statement <- Seq(
            "CREATE PROCEDURE procedure_testcat.ns.p() BEGIN SELECT 1; END",
            "DROP PROCEDURE procedure_testcat.ns.p")) {
          assert(intercept[AnalysisException] {
            sql(statement)
          }.getCondition == "UNSUPPORTED_PROCEDURE_CATALOG")
        }
        for (statement <- Seq(
            "CREATE PROCEDURE spark_catalog.a.b.p() BEGIN SELECT 1; END",
            "DROP PROCEDURE spark_catalog.a.b.p")) {
          assert(intercept[AnalysisException] {
            sql(statement)
          }.getCondition == "REQUIRES_SINGLE_PART_NAMESPACE")
        }
        intercept[AnalysisException] {
          sql("CREATE TEMPORARY PROCEDURE ddl_proc() BEGIN SELECT 1; END")
        }
      } finally {
        sql("USE default")
        sql("DROP NAMESPACE procedure_ns CASCADE")
      }
    }
  }

  test("blank or missing routine literals are rejected by the command") {
    val child = ResolvedIdentifier(spark.sessionState.catalogManager.v2SessionCatalog,
      Identifier.of(Array("default"), "ddl_proc"))
    for (body <- Seq(None, Some("  "))) {
      assert(intercept[AnalysisException] {
        CreateProcedureCommand(child, None, None, body, None, None, None,
          LanguageSQL, ignoreIfExists = false, replace = false).run(spark)
      }.getCondition == "PROCEDURE_CREATION_EMPTY_ROUTINE")
    }
  }

  test("SQL scripting gate and CREATE inside a script") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "false") {
      assert(intercept[SqlScriptingException] {
        sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      }.getCondition == "UNSUPPORTED_FEATURE.SQL_SCRIPTING")
    }
    try {
      sql("BEGIN CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END; END")
      assert(spark.sessionState.catalog.procedureExists(ident))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("SHOW and DESCRIBE procedures from the session catalog") {
    val catalog = spark.sessionState.catalog
    val procedure = StoredProcedureDefinition(ident, None, "BEGIN END", Some("comment"),
      Some(false), Map("sqlConfig.spark.sql.ansi.enabled" -> "true"),
      owner = Some("owner"), createTimeMs = 0L)
    catalog.createProcedure(procedure, ignoreIfExists = false)
    try {
      for (statement <- Seq("SHOW PROCEDURES", "SHOW PROCEDURES IN default",
          "SHOW PROCEDURES FROM spark_catalog.default")) {
        checkAnswer(sql(statement),
          Seq(Row("spark_catalog", Seq("default"), "default", "ddl_proc")))
      }
      val simple = sql("DESCRIBE PROCEDURE spark_catalog.default.ddl_proc")
        .collect().map(_.getString(0)).toSeq
      assert(simple == Seq("Procedure:  spark_catalog.default.ddl_proc", "Parameters: ()"))
      val extended = sql("DESCRIBE PROCEDURE EXTENDED ddl_proc")
        .collect().map(_.getString(0)).toSeq
      assert(extended.exists(_.contains("Comment:       comment")))
      assert(extended.exists(_.contains("Deterministic: false")))
      assert(extended.exists(_.contains("Data Access:   MODIFIES SQL DATA")))
      assert(extended.exists(_.contains("Security Type: INVOKER")))
      assert(!extended.exists(_.contains("Configs:")))
      assert(extended.exists(_.contains("Owner:         owner")))
      assert(extended.exists(_.contains("Body:          BEGIN END")))
      assert(extended.exists(_.contains("Language:      SQL")))
    } finally {
      catalog.dropProcedure(ident, ignoreIfNotExists = true)
    }
  }

  test("SHOW PROCEDURES lists names even if a catalog record is corrupt") {
    val catalog = spark.sessionState.catalog
    val corrupt = FunctionIdentifier("corrupt_proc", Some("default"))
    catalog.externalCatalog.createFunction(
      "default", CatalogFunction(corrupt, StoredProcedure.CLASS_NAME, Seq.empty))
    try {
      sql("CREATE PROCEDURE ddl_proc() BEGIN SELECT 1; END")
      assert(intercept[AnalysisException] {
        catalog.getProcedure(corrupt)
      }.getCondition == "CORRUPTED_CATALOG_PROCEDURE")
      checkAnswer(sql("SHOW PROCEDURES IN default"), Seq(
        Row("spark_catalog", Seq("default"), "default", "corrupt_proc"),
        Row("spark_catalog", Seq("default"), "default", "ddl_proc")))
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
      catalog.externalCatalog.dropFunction("default", "corrupt_proc")
    }
  }

  test("SHOW CREATE PROCEDURE round trips names, modes, defaults and comments") {
    try {
      sql("""CREATE PROCEDURE ddl_proc(INOUT `my param` INT, OUT `col.with.dots` STRING,
        |  `default value` INT DEFAULT 2 COMMENT 'argument')
        |  LANGUAGE SQL SQL SECURITY INVOKER COMMENT 'procedure' NOT DETERMINISTIC
        |  AS BEGIN SELECT 1; END""".stripMargin)
      val ddl = sql("SHOW CREATE PROCEDURE spark_catalog.default.ddl_proc")
        .collect().head.getString(0)
      assert(ddl.contains("CREATE PROCEDURE `spark_catalog`.`default`.`ddl_proc`"))
      assert(ddl.contains("INOUT `my param` INT"))
      assert(ddl.contains("OUT `col.with.dots` STRING"))
      assert(ddl.contains("IN `default value` INT DEFAULT 2 COMMENT 'argument'"))
      assert(ddl.contains("COMMENT 'procedure'"))
      assert(ddl.contains("NOT DETERMINISTIC"))
      assert(ddl.contains("SQL SECURITY INVOKER"))
      val plain = sql("DESCRIBE PROCEDURE ddl_proc").collect().map(_.getString(0)).mkString("\n")
      val extended = sql("DESCRIBE PROCEDURE EXTENDED ddl_proc")
        .collect().map(_.getString(0)).mkString("\n")
      assert(!plain.contains("DEFAULT 2") && !plain.contains("argument"))
      assert(extended.contains("DEFAULT 2") && extended.contains("argument"))
      sql("DROP PROCEDURE ddl_proc")
      sql(ddl)
      assert(sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0) == ddl)
    } finally {
      sql("DROP PROCEDURE IF EXISTS ddl_proc")
    }
  }

  test("DESCRIBE and SHOW CREATE reject nonexistent procedures") {
    for (statement <- Seq("DESCRIBE PROCEDURE missing_proc",
        "DESCRIBE PROCEDURE EXTENDED missing_proc", "SHOW CREATE PROCEDURE missing_proc")) {
      assert(intercept[AnalysisException] {
        sql(statement)
      }.getCondition == "UNRESOLVED_ROUTINE")
    }
  }

  test("SHOW CREATE PROCEDURE escapes comments and handles no parameters") {
    val catalog = spark.sessionState.catalog
    val procedure = StoredProcedureDefinition(ident, None, "BEGIN END", Some("it's \\ tricky"),
      None, Map.empty)
    catalog.createProcedure(procedure, ignoreIfExists = false)
    try {
      val ddl = sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0)
      assert(ddl.contains("`ddl_proc`()"))
      catalog.dropProcedure(ident, ignoreIfNotExists = false)
      sql(ddl)
      assert(catalog.getProcedure(ident).comment == procedure.comment)
      assert(sql("SHOW CREATE PROCEDURE ddl_proc").collect().head.getString(0) == ddl)
    } finally {
      catalog.dropProcedure(ident, ignoreIfNotExists = true)
    }
  }

  test("SHOW PROCEDURES is scoped to the requested database") {
    sql("CREATE SCHEMA procedure_listing")
    try {
      sql("CREATE PROCEDURE procedure_listing.ddl_proc() BEGIN END")
      checkAnswer(sql("SHOW PROCEDURES IN default"), Nil)
      checkAnswer(sql("SHOW PROCEDURES FROM procedure_listing"),
        Row("spark_catalog", Seq("procedure_listing"), "procedure_listing", "ddl_proc"))
    } finally {
      sql("DROP PROCEDURE IF EXISTS procedure_listing.ddl_proc")
      sql("DROP SCHEMA procedure_listing")
    }
  }

  test("an explicit procedure collation applies to parameter types") {
    withSQLConf(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      try {
        sql("CREATE PROCEDURE ddl_proc(a STRING) DEFAULT COLLATION UTF8_LCASE " +
          "BEGIN SELECT 1; END")
        val procedure = spark.sessionState.catalog.getProcedure(ident)
        assert(procedure.inputParam.get.head.dataType.sql.contains("UTF8_LCASE"))
        assert(procedure.properties.get("collation").contains("UTF8_LCASE"))
      } finally {
        sql("DROP PROCEDURE IF EXISTS ddl_proc")
      }
    }
  }

  test("parameter types capture the schema default collation") {
    withSQLConf(SQLConf.SCHEMA_LEVEL_COLLATIONS_ENABLED.key -> "true") {
      sql("CREATE SCHEMA procedure_collation DEFAULT COLLATION UTF8_LCASE")
      try {
        sql("CREATE PROCEDURE procedure_collation.p(a STRING) BEGIN SELECT 1; END")
        val name = FunctionIdentifier("p", Some("procedure_collation"))
        val procedure = spark.sessionState.catalog.getProcedure(name)
        assert(procedure.inputParam.get.head.dataType.sql.contains("UTF8_LCASE"))
        sql("ALTER SCHEMA procedure_collation DEFAULT COLLATION UNICODE")
        assert(spark.sessionState.catalog.getProcedure(name) == procedure)
      } finally {
        sql("DROP PROCEDURE IF EXISTS procedure_collation.p")
        sql("DROP SCHEMA procedure_collation")
      }
    }
  }
}
