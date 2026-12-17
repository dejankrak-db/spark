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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkException, SparkNumberFormatException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SQLProcedureCallSuite extends SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.CATALOG_IMPLEMENTATION, "in-memory")

  test("standalone and scripted CALL return the full last result") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE call_add(a INT, b INT DEFAULT 2) " +
        "BEGIN SELECT -1; SELECT a + b AS result UNION ALL SELECT a + b + 1; END")
      try {
        checkAnswer(sql("CALL call_add(3)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("CALL default.call_add(b => 4, a => 1)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("CALL call_add(1, b => 4)"), Seq(Row(5), Row(6)))
        checkAnswer(sql("BEGIN CALL call_add(3); END"), Seq(Row(5), Row(6)))
      } finally {
        sql("DROP PROCEDURE IF EXISTS call_add")
      }
    }
  }

  test("SQL procedures cannot read caller local variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE read_local() BEGIN SELECT local_secret; END")
      sql("CREATE PROCEDURE read_dynamic_local() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT local_secret'; END")
      try {
        intercept[AnalysisException] {
          sql("BEGIN DECLARE local_secret INT DEFAULT 42; CALL read_local(); END")
        }
        intercept[AnalysisException] {
          sql("BEGIN DECLARE local_secret INT DEFAULT 42; CALL read_dynamic_local(); END")
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS read_local")
        sql("DROP PROCEDURE IF EXISTS read_dynamic_local")
      }
    }
  }

  test("SQL procedures read and set session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE session_value INT DEFAULT 10")
      sql("CREATE PROCEDURE read_session() BEGIN SELECT session.session_value, session_value; END")
      sql("CREATE PROCEDURE set_session(v INT) " +
        "BEGIN SET session.session_value = v; SET session_value = session_value + 1; END")
      try {
        checkAnswer(sql("CALL read_session()"), Row(10, 10))
        sql("CALL set_session(5)").collect()
        checkAnswer(sql("SELECT session.session_value"), Row(6))
        checkAnswer(sql("CALL read_session()"), Row(6, 6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session_value")
        sql("DROP PROCEDURE IF EXISTS read_session")
        sql("DROP PROCEDURE IF EXISTS set_session")
      }
    }
  }

  test("procedure parameters and body locals shadow session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE shadowed INT DEFAULT 1")
      sql("CREATE PROCEDURE shadow_param(shadowed INT) " +
        "BEGIN SET shadowed = shadowed + 10; SELECT shadowed; END")
      sql("CREATE PROCEDURE shadow_local() " +
        "BEGIN DECLARE shadowed INT DEFAULT 20; SET shadowed = shadowed + 1; " +
        "SELECT shadowed, session.shadowed; END")
      try {
        checkAnswer(sql("CALL shadow_param(1)"), Row(11))
        checkAnswer(sql("CALL shadow_local()"), Row(21, 1))
        // Neither procedure assigns the session variable it shadows.
        checkAnswer(sql("SELECT session.shadowed"), Row(1))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS shadowed")
        sql("DROP PROCEDURE IF EXISTS shadow_param")
        sql("DROP PROCEDURE IF EXISTS shadow_local")
      }
    }
  }

  test("nested calls and EXECUTE IMMEDIATE in a procedure body see session variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE nested_value INT DEFAULT 6")
      sql("CREATE PROCEDURE inner_read() BEGIN SELECT nested_value; END")
      sql("CREATE PROCEDURE outer_read() BEGIN CALL inner_read(); SELECT nested_value + 1; END")
      sql("CREATE PROCEDURE dynamic_qualified() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT session.nested_value'; END")
      sql("CREATE PROCEDURE dynamic_unqualified() " +
        "BEGIN EXECUTE IMMEDIATE 'SELECT nested_value + 1'; END")
      try {
        checkAnswer(sql("CALL outer_read()"), Row(7))
        checkAnswer(sql("CALL dynamic_qualified()"), Row(6))
        checkAnswer(sql("CALL dynamic_unqualified()"), Row(7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS nested_value")
        sql("DROP PROCEDURE IF EXISTS inner_read")
        sql("DROP PROCEDURE IF EXISTS outer_read")
        sql("DROP PROCEDURE IF EXISTS dynamic_qualified")
        sql("DROP PROCEDURE IF EXISTS dynamic_unqualified")
      }
    }
  }

  test("unqualified names in a SQL procedure body resolve in the caller's current schema") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE SCHEMA proc_schema_a")
      sql("CREATE SCHEMA proc_schema_b")
      sql("CREATE TABLE proc_schema_a.t (v INT) USING parquet")
      sql("CREATE TABLE proc_schema_b.t (v INT) USING parquet")
      sql("INSERT INTO proc_schema_a.t VALUES (1)")
      sql("INSERT INTO proc_schema_b.t VALUES (2)")
      sql("CREATE PROCEDURE default.read_current_t() BEGIN SELECT v FROM t; END")
      try {
        sql("USE proc_schema_a")
        checkAnswer(sql("CALL default.read_current_t()"), Row(1))
        sql("USE proc_schema_b")
        checkAnswer(sql("CALL default.read_current_t()"), Row(2))
      } finally {
        sql("USE default")
        sql("DROP PROCEDURE IF EXISTS default.read_current_t")
        sql("DROP SCHEMA IF EXISTS proc_schema_a CASCADE")
        sql("DROP SCHEMA IF EXISTS proc_schema_b CASCADE")
      }
    }
  }

  test("SET and USE in a SQL procedure body persist in the caller session") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE SCHEMA proc_use_target")
      // Inside a script, `SET name = value` assigns a variable, so the conf is set with EXECUTE
      // IMMEDIATE.
      sql("CREATE PROCEDURE default.set_and_use() BEGIN " +
        "EXECUTE IMMEDIATE 'SET spark.sql.shuffle.partitions = 7'; USE proc_use_target; END")
      try {
        sql("CALL default.set_and_use()").collect()
        checkAnswer(sql("SET spark.sql.shuffle.partitions"),
          Row("spark.sql.shuffle.partitions", "7"))
        checkAnswer(sql("SELECT current_database()"), Row("proc_use_target"))
      } finally {
        sql("RESET spark.sql.shuffle.partitions")
        sql("USE default")
        sql("DROP PROCEDURE IF EXISTS default.set_and_use")
        sql("DROP SCHEMA IF EXISTS proc_use_target CASCADE")
      }
    }
  }

  test("the caller's SQL configs apply in a SQL procedure body") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE default.divide_by_zero() BEGIN SELECT 1 / CAST(0 AS INT); END")
      try {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          checkAnswer(sql("CALL default.divide_by_zero()"), Row(null))
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          intercept[SparkArithmeticException] { sql("CALL default.divide_by_zero()").collect() }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.divide_by_zero")
      }
    }
  }

  test("OUT and INOUT write back to session and script variables") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE update_proc(IN a INT, OUT b INT, INOUT c INT) " +
        "BEGIN SET b = coalesce(b, 100) + a; SET c = c + 1; SELECT b, c; END")
      sql("DECLARE VARIABLE v_out BIGINT DEFAULT 9")
      sql("DECLARE VARIABLE v_io INT DEFAULT 4")
      try {
        checkAnswer(sql("CALL update_proc(3, session.v_out, session.v_io)"), Row(103, 5))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(103L, 5))
        checkAnswer(sql("CALL update_proc(1, c => session.v_io, b => session.v_out)"),
          Row(101, 6))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(101L, 6))
        val duplicate = intercept[AnalysisException] {
          sql("CALL update_proc(1, session.v_io, session.v_io)")
        }
        assert(duplicate.getCondition == "DUPLICATE_ASSIGNMENTS")
        checkAnswer(sql("SELECT session.v_io"), Row(6))
        checkAnswer(sql("CALL update_proc(session.v_io, session.v_out, session.v_io)"),
          Row(106, 7))
        val script = """BEGIN
          |  DECLARE v_out INT DEFAULT 9;
          |  DECLARE v_io INT DEFAULT 4;
          |  CALL update_proc(3, v_out, v_io);
          |  SELECT v_out, v_io;
          |END""".stripMargin
        checkAnswer(sql(script), Row(103, 5))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(106L, 7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_io")
        sql("DROP PROCEDURE IF EXISTS update_proc")
      }
    }
  }

  test("OUT and INOUT writeback to a session variable the body also sets runs after the body") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      // The body's own assignment to the session variable is replaced by the writeback of the
      // parameter's final value, which is written after the body completes.
      sql("CREATE PROCEDURE set_both(OUT o INT) BEGIN SET session_target = 10; SET o = 20; END")
      sql("CREATE PROCEDURE set_unset(OUT o INT) BEGIN SET session_target = 10; END")
      sql("CREATE PROCEDURE set_keep(INOUT io INT) BEGIN SET session_target = 10; END")
      sql("DECLARE VARIABLE session_target INT DEFAULT 1")
      try {
        sql("CALL set_both(session.session_target)").collect()
        checkAnswer(sql("SELECT session.session_target"), Row(20))
        sql("CALL set_unset(session.session_target)").collect()
        checkAnswer(sql("SELECT session.session_target"), Row(null))
        sql("SET VAR session_target = 3")
        sql("CALL set_keep(session.session_target)").collect()
        checkAnswer(sql("SELECT session.session_target"), Row(3))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session_target")
        sql("DROP PROCEDURE IF EXISTS set_both")
        sql("DROP PROCEDURE IF EXISTS set_unset")
        sql("DROP PROCEDURE IF EXISTS set_keep")
      }
    }
  }

  test("quoted named output parameters") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE quoted_proc(INOUT `Mixed Name` INT) " +
        "BEGIN SET `Mixed Name` = `Mixed Name` + 1; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        sql("CALL quoted_proc(`Mixed Name` => session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS quoted_proc")
      }
    }
  }

  test("nested SQL procedures write back to the calling procedure") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("CREATE PROCEDURE nested_bump(INOUT v INT) BEGIN SET v = v + 1; END")
      sql("CREATE PROCEDURE nested_relay(INOUT v INT) BEGIN CALL nested_bump(v); END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        val result = sql("CALL nested_relay(session.v_out)")
        assert(result.schema.isEmpty)
        checkAnswer(result, Seq.empty)
        checkAnswer(sql("SELECT session.v_out"), Row(6))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS nested_relay")
        sql("DROP PROCEDURE IF EXISTS nested_bump")
      }
    }
  }

  test("labeled LEAVE and handled exceptions preserve output parameters") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE leave_proc(INOUT v INT) proc_label: BEGIN " +
        "SET v = v + 1; LEAVE proc_label; SET v = 999; END proc_label")
      sql("CREATE PROCEDURE handled_proc(OUT v INT) BEGIN " +
        "DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SET v = 7; END; " +
        "SET v = 1; SELECT 1 / 0; SET v = 999; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 5")
      try {
        sql("CALL leave_proc(session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(6))
        sql("CALL handled_proc(session.v_out)")
        checkAnswer(sql("SELECT session.v_out"), Row(7))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP PROCEDURE IF EXISTS leave_proc")
        sql("DROP PROCEDURE IF EXISTS handled_proc")
      }
    }
  }

  test("failed procedures do not write output parameters") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE fail_out(OUT a INT, INOUT b INT) " +
        "BEGIN SET a = 42; SET b = 22; SELECT 1 / 0; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 7")
      sql("DECLARE VARIABLE v_io INT DEFAULT 8")
      try {
        val error = intercept[SparkArithmeticException] {
          sql("CALL fail_out(session.v_out, session.v_io)")
        }
        assert(error.getCondition == "DIVIDE_BY_ZERO")
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(7, 8))
        val script = """BEGIN
          |  DECLARE v_out INT DEFAULT 7;
          |  DECLARE v_io INT DEFAULT 8;
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SELECT v_out, v_io; END;
          |  CALL fail_out(v_out, v_io);
          |END""".stripMargin
        checkAnswer(sql(script), Row(7, 8))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_io")
        sql("DROP PROCEDURE IF EXISTS fail_out")
      }
    }
  }

  test("output and INOUT input types are validated before the procedure body") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI",
        SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      withTable("procedure_type_effect") {
        sql("CREATE TABLE procedure_type_effect(v INT) USING parquet")
        sql("CREATE PROCEDURE bad_out(OUT n INT) " +
          "BEGIN INSERT INTO procedure_type_effect VALUES (1); SET n = 1; END")
        sql("CREATE PROCEDURE bad_inout(INOUT n TIME) " +
          "BEGIN INSERT INTO procedure_type_effect VALUES (2); END")
        sql("DECLARE VARIABLE output_date DATE DEFAULT DATE '2020-01-01'")
        sql("DECLARE VARIABLE input_int INT DEFAULT 1")
        try {
          val outError = intercept[AnalysisException] {
            sql("CALL bad_out(session.output_date)")
          }
          assert(outError.getCondition == "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION")
          checkAnswer(sql("SELECT * FROM procedure_type_effect"), Seq.empty)
          val inoutError = intercept[AnalysisException] {
            sql("CALL bad_inout(session.input_int)")
          }
          assert(inoutError.getCondition == "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
          checkAnswer(sql("SELECT * FROM procedure_type_effect"), Seq.empty)
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS output_date")
          sql("DROP TEMPORARY VARIABLE IF EXISTS input_int")
          sql("DROP PROCEDURE IF EXISTS bad_out")
          sql("DROP PROCEDURE IF EXISTS bad_inout")
        }
      }
    }
  }

  test("INOUT value-dependent output cast fails after the body") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
      withTable("procedure_value_effect") {
        sql("CREATE TABLE procedure_value_effect(v INT) USING parquet")
        sql("CREATE PROCEDURE bad_value(INOUT n STRING) " +
          "BEGIN INSERT INTO procedure_value_effect VALUES (1); SET n = 'not-an-int'; END")
        sql("DECLARE VARIABLE input_int INT DEFAULT 7")
        try {
          val error = intercept[SparkNumberFormatException] {
            sql("CALL bad_value(session.input_int)")
          }
          assert(error.getCondition == "CAST_INVALID_INPUT")
          // STRING-to-INT is a legal SET VARIABLE cast; its value fails only at writeback.
          checkAnswer(sql("SELECT * FROM procedure_value_effect"), Row(1))
          checkAnswer(sql("SELECT session.input_int"), Row(7))
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS input_int")
          sql("DROP PROCEDURE IF EXISTS bad_value")
        }
      }
    }
  }

  test("failed output casts do not partially write caller variables") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI") {
      sql("CREATE PROCEDURE overflow_out(OUT a BIGINT, OUT b BIGINT) " +
        "BEGIN SET a = 20; SET b = 2147483648; END")
      sql("DECLARE VARIABLE v_out INT DEFAULT 7")
      sql("DECLARE VARIABLE v_io INT DEFAULT 8")
      try {
        val error = intercept[SparkArithmeticException] {
          sql("CALL overflow_out(session.v_out, session.v_io)")
        }
        assert(error.getCondition.startsWith("CAST_OVERFLOW"))
        checkAnswer(sql("SELECT session.v_out, session.v_io"), Row(7, 8))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_out")
        sql("DROP TEMPORARY VARIABLE IF EXISTS v_io")
        sql("DROP PROCEDURE IF EXISTS overflow_out")
      }
    }
  }

  test("OUT and INOUT arguments must be bare variables before execution") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      sql("DECLARE VARIABLE out_calls INT DEFAULT 0")
      sql("DECLARE VARIABLE out_value INT DEFAULT 9")
      sql("CREATE PROCEDURE require_out(IN x INT, OUT y INT) BEGIN " +
        "SET session.out_calls = session.out_calls + 1; SET y = x; END")
      sql("CREATE PROCEDURE require_inout(IN x INT, INOUT y INT) BEGIN " +
        "SET session.out_calls = session.out_calls + 1; SET y = y + x; END")
      try {
        val rejected = Seq(
          "CALL require_out(x => 1, y => 42)" -> "\"42\"",
          "CALL require_out(1, NULL)" -> "\"NULL\"",
          "CALL require_out(x => 1, y => 1 + 1)" -> "\"1 + 1\"",
          "CALL require_out(x => 1, y => CAST(out_value AS INT))" ->
            "\"CAST(out_value AS INT)\"",
          "CALL require_inout(x => 1, y => 99)" -> "\"99\"")
        rejected.foreach { case (statement, inputSql) =>
          val error = intercept[AnalysisException] { sql(statement) }
          assert(error.getCondition == "DATATYPE_MISMATCH.SCALAR_WRITEBACK_ARG_NOT_VARIABLE")
          assert(error.getMessageParameters.get("paramIndex") == "second")
          assert(error.getMessageParameters.get("paramName") == "y")
          assert(error.getMessageParameters.get("inputSql") == inputSql)
          checkAnswer(sql("SELECT out_calls"), Row(0))
        }
        Seq("CALL require_out(1, DEFAULT)", "CALL require_inout(1, DEFAULT)").foreach {
          statement =>
            intercept[AnalysisException] { sql(statement) }
            checkAnswer(sql("SELECT out_calls"), Row(0))
        }
        sql("EXPLAIN CALL require_out(1, out_value)").collect()
        checkAnswer(sql("SELECT out_calls, out_value"), Row(0, 9))
      } finally {
        sql("DROP PROCEDURE IF EXISTS require_out")
        sql("DROP PROCEDURE IF EXISTS require_inout")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_calls")
        sql("DROP TEMPORARY VARIABLE IF EXISTS out_value")
      }
    }
  }

  test("OUT argument coercion is evaluated before the body") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      Seq(true, false).foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          sql("DECLARE VARIABLE out_calls INT DEFAULT 0")
          sql("DECLARE VARIABLE out_text STRING DEFAULT 'not-an-int'")
          sql("CREATE PROCEDURE coerce_out(OUT x INT) BEGIN " +
            "SET session.out_calls = session.out_calls + 1; SET x = 1; END")
          try {
            if (ansi) {
              val error = intercept[SparkNumberFormatException] { sql("CALL coerce_out(out_text)") }
              assert(error.getCondition == "CAST_INVALID_INPUT")
              checkAnswer(sql("SELECT out_calls, out_text"), Row(0, "not-an-int"))
            } else {
              sql("CALL coerce_out(out_text)")
              checkAnswer(sql("SELECT out_calls, out_text"), Row(1, "1"))
            }
          } finally {
            sql("DROP PROCEDURE IF EXISTS coerce_out")
            sql("DROP TEMPORARY VARIABLE IF EXISTS out_calls")
            sql("DROP TEMPORARY VARIABLE IF EXISTS out_text")
          }
        }
      }
    }
  }

  test("recursive procedure output writeback obeys nesting limit") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "4") {
      sql("""CREATE PROCEDURE factorial(IN n INT, OUT fact INT) BEGIN
          |  DECLARE previous INT;
          |  IF n > 1 THEN
          |    CALL factorial(n - 1, previous);
          |    SET fact = n * previous;
          |  ELSE
          |    SET fact = 1;
          |  END IF;
          |END""".stripMargin)
      sql("DECLARE VARIABLE factorial_result INT DEFAULT 99")
      try {
        sql("CALL factorial(4, factorial_result)")
        checkAnswer(sql("SELECT factorial_result"), Row(24))
        val error = intercept[SparkException] { sql("CALL factorial(5, factorial_result)") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
        checkAnswer(sql("SELECT factorial_result"), Row(24))
      } finally {
        sql("DROP PROCEDURE IF EXISTS factorial")
        sql("DROP TEMPORARY VARIABLE IF EXISTS factorial_result")
      }
    }
  }

  test("caller handlers can catch exceptions raised in a procedure") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      sql("CREATE PROCEDURE fail_proc() BEGIN SELECT 1 / 0; END")
      try {
        val script = """BEGIN
          |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SELECT 77; END;
          |  CALL fail_proc();
          |END""".stripMargin
        checkAnswer(sql(script), Row(77))
      } finally {
        sql("DROP PROCEDURE IF EXISTS fail_proc")
      }
    }
  }

  test("recursive calls are bounded") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT.key -> "3") {
      sql("CREATE PROCEDURE recurse_proc() BEGIN CALL recurse_proc(); END")
      try {
        val error = intercept[SparkException] { sql("CALL recurse_proc()") }
        assert(error.getCondition == "SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT_EXCEEDED")
      } finally {
        sql("DROP PROCEDURE IF EXISTS recurse_proc")
      }
    }
  }
}
