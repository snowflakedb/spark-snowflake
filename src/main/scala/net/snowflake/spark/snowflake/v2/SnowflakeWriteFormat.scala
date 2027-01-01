/*
 * Copyright 2015-2025 Snowflake Computing
 * Copyright 2015 TouchType Ltd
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

package net.snowflake.spark.snowflake.v2

import java.sql.{Date, Timestamp}
import java.util.Base64

import net.snowflake.spark.snowflake.{Conversions, JDBCWrapper, Utils}
import net.snowflake.spark.snowflake.DefaultJDBCWrapper.{snowflakeStyleSchema, snowflakeStyleString}
import net.snowflake.spark.snowflake.Parameters.MergedParameters
import net.snowflake.spark.snowflake.io.SupportedFormat
import net.snowflake.spark.snowflake.io.SupportedFormat.SupportedFormat
import org.apache.spark.sql.types._

/**
 * How rows are written to Snowflake: the upload format, column mapping against the target
 * table, and the conversion of each value to the upload format.
 */
private[snowflake] object SnowflakeWriteFormat {

  /** Chooses the upload format and resolves column mapping against the target table. */
  def prepareWrite(
      dataSchema: StructType,
      params: MergedParameters,
      jdbcWrapper: JDBCWrapper): SupportedFormat = {
    val format: SupportedFormat = {
      if (params.useParquetInWrite()) {
        SupportedFormat.PARQUET
      } else if (Utils.containVariant(dataSchema)){
        if (params.useJsonInWrite()) SupportedFormat.JSON else SupportedFormat.PARQUET
      }
      else {
        SupportedFormat.CSV
      }
    }

    if (params.columnMap.isEmpty && params.columnMapping == "name") {
      val conn = jdbcWrapper.getConnector(params)
      try {
        val toSchema: Option[StructType] = Some(
          Utils.removeQuote(
            jdbcWrapper.resolveTable(conn, params.table.get.name, params)
          )
        )
        params.setColumnMap(Option(dataSchema), toSchema)
      } finally conn.close()
    } else if (params.columnMap.isDefined && format == SupportedFormat.PARQUET){
      val conn = jdbcWrapper.getConnector(params)
      try {
        val toSchema = Utils.removeQuote(
            jdbcWrapper.resolveTable(conn, params.table.get.name, params)
          )
        params.columnMap match {
          case Some(map) =>
            map.values.foreach{
              value =>
                if (!toSchema.fieldNames.contains(value) &&
                  !toSchema.fieldNames.contains(value.toUpperCase)){
                  throw new IllegalArgumentException(
                    s"Column with name $value does not match any column in snowflake table")
                }
            }
        }
      } finally conn.close()
    }

    if (format == SupportedFormat.PARQUET){
      val conn = jdbcWrapper.getConnector(params)
      try{
        if (jdbcWrapper.tableExists(params, params.table.get.name)){
          val toSchema = jdbcWrapper.resolveTable(conn, params.table.get.name, params)
          params.setSnowflakeTableSchema(snowflakeStyleSchema(toSchema, params))
        }
      } finally conn.close()
    }

    format
  }

  /**
   * function that map spark style column name to snowflake style column name
  */
  def mapColumn(schema: StructType,
                params: MergedParameters,
                snowflakeStyle: Boolean
               ): StructType = {
    params.columnMap match {
      case Some(map) =>
        StructType(schema.map {
          case StructField(name, dataType, nullable, metadata) =>
            StructField(
              params.replaceSpecialCharacter(
                if (snowflakeStyle) {
                  snowflakeStyleString(map.getOrElse(name, name), params)
                } else {
                  map.getOrElse(name, name)
                }, snowflakeStyle),
              dataType match {
                case datatype: StructType =>
                  mapColumn(datatype, params, snowflakeStyle = false)
                case _ =>
                  dataType
              },
              nullable,
              metadata
            )
        })
      case _ =>
        val newSchema = if (params.snowflakeTableSchema == null) {
          if (snowflakeStyle) {
            snowflakeStyleSchema(schema, params)
          } else {
            schema
          }
        } else {
          StructType(schema.zip(params.snowflakeTableSchema).map{
            case (field1, field2) =>
              StructField(
                field2.name,
                field1.dataType,
                field1.nullable,
                field1.metadata
              )
          }
          )
        }
        StructType(newSchema.map {
          case StructField(name, dataType, nullable, metadata) =>
            StructField(
              params.replaceSpecialCharacter(name, snowflakeStyle),
              dataType match {
                case datatype: StructType =>
                  mapColumn(datatype, params, snowflakeStyle = false)
                case _ =>
                  dataType
              },
              nullable,
              metadata
            )
        })
    }
  }

  def prepareSchemaForJson(schema: StructType): StructType =
    StructType.apply(schema.map{
      // Binary types will be converted to String type before COPY
      case field: StructField if field.dataType == BinaryType =>
        StructField(field.name, StringType, field.nullable, field.metadata)
      case other => other
    })

  def genConversionFunctionsForJson(schema: StructType,
                                    params: MergedParameters): Array[Any => Any] =
    schema.fields.map(field =>
      field.dataType match {
        case StringType =>
          (v: Any) =>
            if (params.trimSpace) {
              v.toString.trim
            } else v
        case BinaryType =>
          (v: Any) =>
            v match {
              case null => ""
              case bytes: Array[Byte] => Base64.getEncoder.encodeToString(bytes)
            }
        case _ => (input: Any) => input
      }
    )

  /** The input columns to keep with column mapping, in column map order. */
  def columnMapIndices(schema: StructType, params: MergedParameters): Option[Array[Int]] =
    params.columnMap.map(_.keys.toArray.map { name =>
      val exact = schema.fieldNames.indexOf(name)
      val index = if (exact >= 0) exact else schema.fieldNames.indexWhere(_.equalsIgnoreCase(name))
      if (index < 0) {
        throw new IllegalArgumentException(
          s"Incorrect column name when column mapping: $name is not in ${schema.simpleString}")
      }
      index
    })

  // Prepare a set of conversion functions, based on the schema
  def genConversionFunctions(schema: StructType, params: MergedParameters): Array[Any => Any] =
    schema.fields.map { field =>
      field.dataType match {
        case DateType =>
          (v: Any) =>
            v match {
              case null => ""
              case t: Timestamp => Conversions.formatTimestamp(t)
              case d: Date => Conversions.formatDate(d)
            }
        case TimestampType =>
          (v: Any) =>
          {
            if (v == null) ""
            else Conversions.formatTimestamp(v.asInstanceOf[Timestamp])
          }
        case StringType =>
          (v: Any) =>
          {
            if (v == null) ""
            else {
              val trimmed = if (params.trimSpace) {
                v.toString.trim
              } else v
              Conversions.formatString(trimmed.asInstanceOf[String])
            }
          }
        case BinaryType =>
          (v: Any) =>
            v match {
              case null => ""
              case bytes: Array[Byte] => Base64.getEncoder.encodeToString(bytes)
            }
        case _ =>
          (v: Any) =>
            Conversions.formatAny(v)
      }
    }
}
