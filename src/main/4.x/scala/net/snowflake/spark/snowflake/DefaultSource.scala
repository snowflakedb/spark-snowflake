/*
 * Copyright 2015-2018 Snowflake Computing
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

package net.snowflake.spark.snowflake

/**
  * Snowflake Source implementation for Spark SQL (Spark 4.x).
  * [[CreatableRelationVariantSupport]] allows Spark native
  * [[org.apache.spark.sql.types.VariantType]] in saves, which serialize it through JSON or
  * Parquet (see
  * [[net.snowflake.spark.snowflake.v2.SnowflakeWriteFormat]]).
  */
class DefaultSource(jdbcWrapper: JDBCWrapper)
    extends SnowflakeDataSource(jdbcWrapper)
    with CreatableRelationVariantSupport {

  /**
    * Default constructor required by Data Source API
    */
  def this() = this(DefaultJDBCWrapper)
}
