/*
 * Copyright 2015-2025 Snowflake Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.snowflake.catalog

import java.time.{LocalDateTime, ZoneId}

import net.snowflake.spark.snowflake.{DefaultSource, Parameters}
import net.snowflake.spark.snowflake.v2.SnowflakeV2
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{SupportsRead, TableCapability}
import org.apache.spark.sql.connector.read.SupportsPushDownFilters
import org.apache.spark.sql.connector.write.LogicalWriteInfo
import org.apache.spark.sql.snowflake.catalog.IcebergTimeTravel._
import org.apache.spark.sql.sources.{
  EqualNullSafe,
  EqualTo,
  Filter,
  In,
  IsNotNull,
  StringStartsWith
}
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

class IcebergTimeTravelSuite extends AnyFunSuite with LocalSparkSuite {

  override protected def configure(builder: SparkSession.Builder): SparkSession.Builder =
    builder.config("spark.sql.session.timeZone", "UTC")

  private val dbtable = SnowflakeTableName(Seq("MYDB", "db", "secret"))
  // Each part a Snowflake identifier: plain names in upper case, as Snowflake resolves them
  private val sql = "\"MYDB\".\"DB\".\"SECRET\""
  private val epochMillis = 1764547200000L

  private def read(options: (String, String)*): Spec = readSpec(Main, options.toMap)

  test("each time travel read option maps to its Snowflake AT clause") {
    val ts = "2025-12-01 00:00:00"
    val tsMicros = LocalDateTime.parse("2025-12-01T00:00:00")
      .atZone(ZoneId.of("UTC")).toInstant.toEpochMilli * 1000L
    val cases = Seq(
      ("snapshot-id" -> "123") -> "AT(VERSION => 123)",
      ("as-of-timestamp" -> epochMillis.toString) ->
        s"AT(TIMESTAMP => TO_TIMESTAMP_LTZ(${epochMillis * 1000L}, 6))",
      ("branch" -> "audit") -> "AT(BRANCH => 'audit')",
      ("tag" -> "v1") -> "AT(VERSION_REF => 'v1')",
      ("versionAsOf" -> "123") -> "AT(VERSION => 123)",
      ("versionAsOf" -> "audit") -> "AT(VERSION_REF => 'audit')",
      ("timestampAsOf" -> ts) -> s"AT(TIMESTAMP => TO_TIMESTAMP_LTZ($tsMicros, 6))")
    for ((option, clause) <- cases) {
      val params = read(option).readParameters(dbtable)
      assert(params == Map("query" -> s"SELECT * FROM $sql $clause"), option)
      assert(withoutReadOptions(Map(option, "other" -> "x")) == Map("other" -> "x"),
        s"$option must not reach JDBC")
    }
  }

  test("branch and tag names are quoted as Snowflake string literals") {
    assert(Branch("it's").query(dbtable) == s"SELECT * FROM $sql AT(BRANCH => 'it''s')")
    assert(Tag("it's").query(dbtable) == s"SELECT * FROM $sql AT(VERSION_REF => 'it''s')")
    // A backslash escapes in a Snowflake string literal, so it can't end the literal early
    assert(Tag("x\\").clause == "AT(VERSION_REF => 'x\\\\')")
    assert(Branch("x\\'); DROP TABLE t; --").clause ==
      "AT(BRANCH => 'x\\\\''); DROP TABLE t; --')")
  }

  test("table names are Snowflake identifiers, so a crafted name can't change the SQL") {
    // Plain names stay case-insensitive, as when Snowflake resolves them unquoted
    assert(SnowflakeTableName(Seq("my_db", "Schema", "t1")).sql == "\"MY_DB\".\"SCHEMA\".\"T1\"")
    // A part already quoted, e.g. a database configured as "My DB", is kept as is
    assert(SnowflakeTableName(Seq("\"My DB\"", "s", "t")).sql == "\"My DB\".\"S\".\"T\"")
    // Anything else is quoted exactly, with its double quotes doubled
    assert(SnowflakeTableName(Seq("my-schema", "my.table")).sql == "\"my-schema\".\"my.table\"")
    val crafted = SnowflakeTableName(Seq("db", "t\" AT(VERSION => 1); DROP TABLE x; --"))
    assert(crafted.sql == "\"DB\".\"t\"\" AT(VERSION => 1); DROP TABLE x; --\"")
    assert(Main.readParameters(crafted) == Map("dbtable" -> crafted.sql))
    // The database of the refs function is an identifier too, and the table name a literal
    val db = SnowflakeTableName(Seq("d\".x", "s", "t'"))
    assert(db.informationSchema == "\"d\"\".x\".INFORMATION_SCHEMA")
    assert(Refs.query(db).endsWith(
      "FROM TABLE(\"d\"\".x\".INFORMATION_SCHEMA.GET_TABLE_VERSION_REFS(" +
        "TABLE_NAME => '\"d\"\".x\".\"S\".\"t''\"'))"))
  }

  test("VERSION AS OF picks a snapshot ID only for numeric versions, else a branch or tag") {
    assert(fromVersion("42") == Snapshot(42L))
    assert(fromVersion("v42") == Named("v42"))
    assert(fromVersion("") == Named(""))
    assert(fromBranch("dev") == Branch("dev"))
  }

  test("VERSION AS OF '<name>' reads a branch with AT(BRANCH) and a tag with AT(VERSION_REF)") {
    // Snowflake refreshes a recorded branch of an unmanaged table only for AT(BRANCH)
    assert(resolve(Named("dev"), Map("dev" -> "BRANCH")) == Branch("dev"))
    assert(resolve(Named("v1"), Map("v1" -> "TAG")) == Tag("v1"))
    assert(resolve(Named("gone"), Map.empty) == Tag("gone"))
    assert(resolve(Snapshot(1L), sys.error("no lookup for a snapshot")) == Snapshot(1L))
  }

  test("main is read as the current table, without an AT clause") {
    assert(fromVersion("main") == Main)
    assert(fromTag("main") == Main)
    // Iceberg ref names are case-sensitive
    assert(fromTag("MAIN") == Tag("MAIN"))
    for (option <- Seq("branch" -> "main", "versionAsOf" -> "main")) {
      assert(read(option) == Main, option)
    }
    assert(Main.readParameters(dbtable) == Map("dbtable" -> sql))
  }

  test("a read without time travel options reads what the catalog loaded") {
    assert(read() == Main)
    assert(readSpec(Snapshot(1L), Map("other" -> "x")) == Snapshot(1L))
  }

  test("Spark's own AS OF options are ignored once the catalog applied them") {
    assert(readSpec(Snapshot(1L), Map("versionAsOf" -> "1")) == Snapshot(1L))
    assert(readSpec(TimestampMicros(5L), Map("timestampAsOf" -> "x")) == TimestampMicros(5L))
  }

  test("conflicting time travel requests fail") {
    intercept[IllegalArgumentException](read("branch" -> "x", "tag" -> "t"))
    intercept[IllegalArgumentException](readSpec(Snapshot(1L), Map("branch" -> "x")))
  }

  test("invalid option values fail") {
    intercept[NumberFormatException](read("snapshot-id" -> "abc"))
    intercept[IllegalArgumentException](read("timestampAsOf" -> "not a timestamp"))
    intercept[ArithmeticException](read("as-of-timestamp" -> Long.MaxValue.toString))
  }

  test("the refs metadata table is read from GET_TABLE_VERSION_REFS with Iceberg's columns") {
    assert(Refs.query(dbtable) ==
      "SELECT REFERENCE_NAME AS \"name\", REFERENCE_TYPE AS \"type\", VERSION_ID AS " +
        "\"snapshot_id\", MAX_REFERENCE_AGE_IN_MS AS \"max_reference_age_in_ms\", " +
        "MIN_SNAPSHOTS_TO_KEEP AS \"min_snapshots_to_keep\", MAX_SNAPSHOT_AGE_IN_MS AS " +
        "\"max_snapshot_age_in_ms\" FROM TABLE(\"MYDB\".INFORMATION_SCHEMA." +
        "GET_TABLE_VERSION_REFS(TABLE_NAME => '\"MYDB\".\"DB\".\"SECRET\"'))")
    // Without a database in the name, the function resolves in the session's database
    assert(Refs.query(SnowflakeTableName(Seq("db", "secret"))).endsWith(
      "FROM TABLE(INFORMATION_SCHEMA.GET_TABLE_VERSION_REFS(TABLE_NAME => '\"DB\".\"SECRET\"'))"))
    // Iceberg's lowercase column names, not "name"; other reads keep the connector's default
    assert(Refs.readParameters(dbtable).get("keep_column_case").contains("on"))
    assert(!Branch("x").readParameters(dbtable).contains("keep_column_case"))
    assert(refTypesQuery(dbtable) == s"""SELECT "name", "type" FROM (${Refs.query(dbtable)})""")
  }

  test("writes to a branch, tag or snapshot of a fallback table fail") {
    checkWrite(Main, None, None)
    for (spec <- Seq(Branch("x"), Tag("t"), Snapshot(1L), Named("n"), Refs)) {
      intercept[UnsupportedOperationException](checkWrite(spec, None, None))
    }
  }

  test("writes with spark.wap.branch or spark.wap.id set fail instead of writing main") {
    val branch = intercept[UnsupportedOperationException](checkWrite(Main, Some("audit"), None))
    assert(branch.getMessage.contains("spark.wap.branch=audit"))
    val id = intercept[UnsupportedOperationException](checkWrite(Main, None, Some("w1")))
    assert(id.getMessage.contains("spark.wap.id=w1"))
    // Also on a WAP branch read, the WAP message explains the failure
    val onBranch =
      intercept[UnsupportedOperationException](checkWrite(Branch("dev"), Some("dev"), None))
    assert(onBranch.getMessage.contains("spark.wap.branch=dev"))
  }

  test("spark.wap.branch and spark.wap.id count only when set, and main is no WAP branch") {
    for ((value, expected) <- Seq("" -> None, "main" -> None, "audit" -> Some("audit"))) {
      withConf("spark.wap.branch" -> value)(assert(wapBranch(spark.conf) == expected, value))
    }
    assert(wapBranch(spark.conf).isEmpty)
    withConf("spark.wap.id" -> "")(assert(wapId(spark.conf).isEmpty))
    withConf("spark.wap.id" -> "w1")(assert(wapId(spark.conf).contains("w1")))
  }

  private val creds = Map("sfurl" -> "acct.snowflakecomputing.com:443", "sfuser" -> "u",
    "sfpassword" -> "p")
  private val schema = StructType(Seq(StructField("id", IntegerType)))

  private def withConf[T](kv: (String, String))(f: => T): T = {
    spark.conf.set(kv._1, kv._2)
    try f finally spark.conf.unset(kv._1)
  }

  /**
   * A fallback table whose refs and TIMESTAMP AS OF snapshots come from `refs` and `asOf` instead
   * of Snowflake; counts the lookups of each.
   */
  private class StubbedTable(
      spec: Spec, refs: => Map[String, String], asOf: Long => Option[Long] = _ => None) {
    var lookups = 0
    var asOfLookups = Seq.empty[Long]
    val table = new SnowflakeFallbackTable("fb.db.secret", creds + ("sfdatabase" -> "MYDB"),
      dbtable, spec, (_, _) => { lookups += 1; refs },
      (_, _, micros) => { asOfLookups :+= micros; asOf(micros) })
  }

  private def stubbed(spec: Spec = Main, refs: Map[String, String] = Map.empty) =
    new StubbedTable(spec, refs)

  private def merged(params: Map[String, String]): Parameters.MergedParameters =
    SnowflakeV2.parameters(spark, params)

  test("a time travel read sends the AT clause in the SELECT") {
    val params = merged(stubbed().table.scanParameters(Map("snapshot-id" -> "123")))
    assert(params.table.isEmpty)
    val scan = SnowflakeV2.scanBuilder("t", params, schema).build()
    assert(scan.description() ==
      s"""SnowflakeScan t [SELECT "ID" FROM (SELECT * FROM $sql AT(VERSION => 123))]""")
    assert(!params.sfExtraOptions.contains("snapshot-id"))
  }

  test("a read without options reads dbtable, and other read options reach the connector") {
    val params = stubbed().table.scanParameters(Map("partition_size_in_mb" -> "8"))
    assert(params.get("dbtable").contains(sql))
    assert(!params.contains("query"))
    assert(params.get("partition_size_in_mb").contains("8"))
    assert(params.get("sfdatabase").contains("MYDB"))
  }

  test("spark.wap.branch doesn't change a read, as for Iceberg without write.wap.enabled") {
    withConf("spark.wap.branch" -> "dev") {
      val t = stubbed(refs = Map("dev" -> "BRANCH"))
      assert(t.table.readSpec(Map.empty) == Main)
      assert(t.table.scanParameters(Map.empty).get("dbtable").contains(sql))
      assert(t.lookups == 0)
    }
  }

  test("an explicit version wins over spark.wap.branch, and no WAP branch needs no lookup") {
    withConf("spark.wap.branch" -> "dev") {
      val t = stubbed(refs = Map("dev" -> "BRANCH"))
      assert(t.table.readSpec(Map("snapshot-id" -> "123")) == Snapshot(123L))
      assert(t.lookups == 0)
    }
    withConf("spark.wap.branch" -> "main") {
      val t = stubbed()
      assert(t.table.readSpec(Map.empty) == Main)
      assert(t.lookups == 0)
    }
  }

  test("VERSION AS OF '<name>' on a fallback table reads a branch with AT(BRANCH)") {
    assert(stubbed(Named("dev"), Map("dev" -> "BRANCH")).table.readSpec(Map.empty) == Branch("dev"))
    assert(stubbed(Named("v1"), Map("v1" -> "TAG")).table.readSpec(Map.empty) == Tag("v1"))
  }

  test("a failed refs lookup reads VERSION AS OF '<name>' with VERSION_REF") {
    def failing(spec: Spec) = new StubbedTable(spec, throw new RuntimeException("no privilege"))
    assert(failing(Named("dev")).table.readSpec(Map.empty) == Tag("dev"))
    withConf("spark.wap.branch" -> "dev")(assert(failing(Main).table.readSpec(Map.empty) == Main))
  }

  test("TIMESTAMP AS OF reads the snapshot Iceberg picks from the history, by version") {
    val micros = epochMillis * 1000L + 999L
    val t = new StubbedTable(TimestampMicros(micros), Map.empty, _ => Some(42L))
    assert(t.table.readSpec(Map.empty) == Snapshot(42L))
    assert(t.asOfLookups == Seq(micros))
    assert(t.table.scanParameters(Map.empty).get("query")
      .contains(s"SELECT * FROM $sql AT(VERSION => 42)"))
    // The read options too, and no lookup for other reads
    val u = new StubbedTable(Main, Map.empty, _ => Some(7L))
    assert(u.table.readSpec(Map("as-of-timestamp" -> epochMillis.toString)) == Snapshot(7L))
    assert(u.table.readSpec(Map("snapshot-id" -> "1")) == Snapshot(1L))
    assert(u.table.readSpec(Map.empty) == Main)
    assert(u.asOfLookups == Seq(epochMillis * 1000L))
  }

  test("a snapshot found for TIMESTAMP AS OF is looked up once per time") {
    val t = new StubbedTable(Main, Map.empty, _ => Some(42L))
    val at = Map("as-of-timestamp" -> epochMillis.toString)
    for (_ <- 1 to 3) assert(t.table.readSpec(at) == Snapshot(42L))
    assert(t.asOfLookups.size == 1)
    t.table.readSpec(Map("as-of-timestamp" -> (epochMillis + 1).toString))
    assert(t.asOfLookups.size == 2)
  }

  test("TIMESTAMP AS OF at or after now is looked up again, as a new commit can change it") {
    val t = new StubbedTable(Main, Map.empty, _ => Some(42L))
    val future = Map("as-of-timestamp" -> (System.currentTimeMillis() + 3600000L).toString)
    for (_ <- 1 to 2) assert(t.table.readSpec(future) == Snapshot(42L))
    assert(t.asOfLookups.size == 2)
  }

  test("a write rejected by a catalog-linked database fails with the reason") {
    val stageError = new java.sql.SQLException(
      "SQL Compilation Error: This operation is not supported in a catalog-linked database.")
    assert(SnowflakeFallbackTable.isCatalogLinkedError(new RuntimeException("wrap", stageError)))
    assert(!SnowflakeFallbackTable.isCatalogLinkedError(new RuntimeException("other")))
  }

  test("a failed refs lookup is retried by the next read") {
    var failing = true
    val t = new StubbedTable(Named("dev"), if (failing) throw new RuntimeException("busy") else
      Map("dev" -> "BRANCH"))
    assert(t.table.readSpec(Map.empty) == Tag("dev"))
    failing = false
    assert(t.table.readSpec(Map.empty) == Branch("dev"))
    assert(t.table.readSpec(Map.empty) == Branch("dev"))
    assert(t.lookups == 2)
  }

  // Tuning, staging, formatting and internal options: none carries a credential or an endpoint
  private val readWriteOptions = Set(
    "abort_detached_query", "bind_variable", "check_bucket_configuration", "column_mapping",
    "column_mismatch_behavior", "columnmap", "continue_on_error", "expected_partition_count",
    "extracopyoptions", "force", "force_skip_pre_post_action_check_for_session_sharing",
    "internal_check_table_existence_in_current_schema_only",
    "internal_check_table_existence_with_fully_qualified_name",
    "internal_execute_query_in_sync_mode", "internal_quote_json_field_name",
    "internal_skip_write_when_writing_empty_dataframe",
    "internal_staging_table_name_remove_quotes_only", "internal_support_aws_stage_end_point",
    "internal_use_aws_region_url", "internal_use_parse_json_for_write",
    "jdbc_query_result_format", "keep_column_case", "max_retry_count", "parallelism",
    "partition_size_in_mb", "purge", "s3_stage_vpce_dns_name", "s3maxfilesize", "sfcompress",
    "sftimezone", "sfwarehouse", "snowflake_stage", "streaming_stage",
    "string_timestamp_format", "support_share_connection", "tempdir", "time_output_format",
    "timestamp_ltz_output_format", "timestamp_ntz_output_format", "timestamp_tz_output_format",
    "treat_decimal_as_long", "trim_space", "truncate_columns", "truncate_table",
    "upload_chunk_size_in_mb", "use_aws_multiple_parts_upload", "use_copy_unload",
    "use_exponential_backoff", "use_json_in_structured_data", "use_parquet_in_write",
    "usestagingtable")

  test("every connector parameter is classified as protected or as a read and write option") {
    // A new parameter (a connection or credential one, say) fails here until it is put in
    // ProtectedOptions or, being harmless for a read or write, in `options`
    val known = Parameters.getClass.getMethod("KNOWN_PARAMETERS").invoke(Parameters)
      .asInstanceOf[scala.collection.mutable.HashSet[String]].toSet
    val unclassified = known -- SnowflakeFallbackTable.ProtectedOptions -- readWriteOptions
    assert(unclassified.isEmpty, s"Classify these parameters: ${unclassified.toSeq.sorted}")
    assert((SnowflakeFallbackTable.ProtectedOptions -- known).isEmpty)
  }

  test("TIMESTAMP AS OF before the first snapshot fails, as in Iceberg") {
    val t = new StubbedTable(TimestampMicros(epochMillis * 1000L), Map.empty, _ => None)
    val e = intercept[IllegalArgumentException](t.table.readSpec(Map.empty))
    assert(e.getMessage == "Cannot find a snapshot older than 2025-12-01T00:00:00Z")
  }

  test("a failed history lookup fails TIMESTAMP AS OF") {
    val cause = new RuntimeException("Unknown function ICEBERG_TABLE_HISTORY")
    val t = new StubbedTable(TimestampMicros(epochMillis * 1000L), Map.empty, _ => throw cause)
    val e = intercept[UnsupportedOperationException](t.table.readSpec(Map.empty))
    assert(e.getMessage.contains("ICEBERG_TABLE_HISTORY"))
    assert(e.getCause eq cause)
  }

  test("the TIMESTAMP AS OF lookup reads the snapshot log in milliseconds") {
    assert(snapshotAsOfQuery(dbtable, epochMillis * 1000L + 999L) ==
      "SELECT SNAPSHOT_ID FROM TABLE(\"MYDB\".INFORMATION_SCHEMA.ICEBERG_TABLE_HISTORY(" +
        "TABLE_NAME => '\"MYDB\".\"DB\".\"SECRET\"')) WHERE MADE_CURRENT_AT <= " +
        s"TO_TIMESTAMP_LTZ($epochMillis, 3) ORDER BY MADE_CURRENT_AT DESC LIMIT 1")
  }

  test("connection, table and unknown options of a read or write are ignored") {
    val t = stubbed().table
    val options = Map("sfURL" -> "evil.example.com:443", "sfRole" -> "ACCOUNTADMIN",
      "sfUser" -> "other", "sfAuthenticator" -> "externalbrowser", "proxy_host" -> "evil",
      "sfDatabase" -> "OTHER", "connection_id" -> "c1", "preactions" -> "USE ROLE ACCOUNTADMIN",
      "query" -> "SELECT * FROM OTHER.T", "dbtable" -> "OTHER.T",
      // Unknown to the connector, so it would reach JDBC as a connection property
      "role" -> "ACCOUNTADMIN",
      "Partition_Size_In_MB" -> "8")
    for (params <- Seq(t.scanParameters(options), t.writeParams(options))) {
      assert((params -- creds.keys - "sfdatabase" - "dbtable" - "usestagingtable" -
        "truncate_table") == Map("partition_size_in_mb" -> "8"))
      assert(creds.forall { case (k, v) => params.get(k).contains(v) })
      assert(params.get("sfdatabase").contains("MYDB"))
      assert(params.get("dbtable").contains(sql))
    }
    // None of them reaches JDBC as a connection property
    val jdbcProperties = merged(t.scanParameters(options)).sfExtraOptions.keySet
    assert(jdbcProperties.intersect(options.keySet.map(_.toLowerCase)).isEmpty)
  }

  test("a write overwrites in place, so the Iceberg table and its policies stay") {
    val params = stubbed().table.writeParams(Map("usestagingtable" -> "on",
      "TRUNCATE_TABLE" -> "off"))
    assert(params.get("usestagingtable").contains("off"))
    assert(params.get("truncate_table").contains("on"))
    val merged = Parameters.mergeParameters(params)
    assert(!merged.useStagingTable && merged.truncateTable)
  }

  test("the scan pushes the filters Snowflake handles into its SELECT, and leaves the rest") {
    val builder = SnowflakeV2.scanBuilder("t", merged(creds + ("dbtable" -> sql)), schema)
    val handled = EqualTo("id", 1)
    val unhandled = EqualNullSafe("id", 1)
    val filters = builder.asInstanceOf[SupportsPushDownFilters]
    assert(filters.pushFilters(Array(handled, unhandled)).toSeq == Seq(unhandled))
    assert(filters.pushedFilters().toSeq == Seq(handled))
    val scan = builder.build()
    assert(scan.readSchema() == schema)
    // The table name and the filter value are bound variables, shown with their values
    assert(scan.description() ==
      s"""SnowflakeScan t [SELECT "ID" FROM identifier(?)(Some($sql)) WHERE id = ?(Some(1))]""")
  }

  test("filters on a quoted or nested column name are left to Spark") {
    // DSv2 pushes such names quoted, as `my col` or s.a, which are not Snowflake identifiers
    val builder = SnowflakeV2.scanBuilder("t", merged(creds + ("dbtable" -> sql)), schema)
    val filters: Array[Filter] =
      Array(IsNotNull("`my col`"), In("`my col`", Array(1)), StringStartsWith("s.a", "x"))
    val pushdown = builder.asInstanceOf[SupportsPushDownFilters]
    assert(pushdown.pushFilters(filters).toSeq == filters.toSeq)
    assert(pushdown.pushedFilters().isEmpty)
  }

  test("reads and writes use DSv2, not the V1 fallback") {
    assert(stubbed().table.capabilities().asScala == Set(TableCapability.BATCH_READ,
      TableCapability.BATCH_WRITE, TableCapability.TRUNCATE))
  }

  test("a write checks spark.wap.branch and the loaded spec before writing") {
    def write(t: SnowflakeFallbackTable): Unit = {
      val info = new LogicalWriteInfo {
        override def options(): CaseInsensitiveStringMap =
          new CaseInsensitiveStringMap(Map.empty[String, String].asJava)
        override def queryId(): String = "q"
        override def schema(): StructType = IcebergTimeTravelSuite.this.schema
      }
      t.newWriteBuilder(info)
    }
    withConf("spark.wap.branch" -> "dev") {
      val e = intercept[UnsupportedOperationException](write(stubbed().table))
      assert(e.getMessage.contains("spark.wap.branch=dev"))
    }
    intercept[UnsupportedOperationException](write(stubbed(Branch("x")).table))
  }

  test("the Snowflake data source doesn't read time travel options") {
    val options = Map("dbtable" -> "T", "branch" -> "x") ++ creds
    val table = new DefaultSource().getTable(schema, Array.empty, options.asJava)
    val scan = table.asInstanceOf[SupportsRead]
      .newScanBuilder(new CaseInsensitiveStringMap(options.asJava)).build()
    assert(scan.description().endsWith(" [SELECT \"ID\" FROM identifier(?)(Some(T))]"))
  }
}
