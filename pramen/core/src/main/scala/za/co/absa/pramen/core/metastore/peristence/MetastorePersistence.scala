/*
 * Copyright 2022 ABSA Group Limited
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

package za.co.absa.pramen.core.metastore.peristence

import com.typesafe.config.Config
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api.DataFormat
import za.co.absa.pramen.core.metastore.MetaTableStats
import za.co.absa.pramen.core.metastore.model.{HiveConfig, MetaTable}
import za.co.absa.pramen.core.utils.hive.QueryExecutor

import java.time.LocalDate

trait MetastorePersistence {
  def loadTable(infoDateFrom: Option[LocalDate], infoDateTo: Option[LocalDate]): DataFrame

  def saveTable(infoDate: LocalDate, df: DataFrame, numberOfRecordsEstimate: Option[Long]): MetaTableStats

  def getStats(infoDate: LocalDate, onlyForCurrentBatchId: Boolean): MetaTableStats

  def createOrUpdateHiveTable(infoDate: LocalDate,
                              hiveTableName: String,
                              queryExecutor: QueryExecutor,
                              hiveConfig: HiveConfig): Unit

  def repairHiveTable(hiveTableName: String,
                      queryExecutor: QueryExecutor,
                      hiveConfig: HiveConfig): Unit

  def isRepartitioningSupported: Boolean

  def repartitionPhase1(infoDateColumn: String, infoDateFormat: String, infoDateFrom: LocalDate, infoDateTo: LocalDate, outputInfoDate: LocalDate): Unit = {}

  def repartitionPhase2(infoDateColumn: String, infoDateFormat: String, infoDateFrom: LocalDate, infoDateTo: LocalDate, outputInfoDate: LocalDate): Unit = {}
}

object MetastorePersistence {
  private val log = LoggerFactory.getLogger(this.getClass)

  /**
    * Creates a metastore persistence handler for the given metastore table, based on the table's data format.
    *
    * Depending on the format (Parquet, Delta, Iceberg, Raw, transient eager, transient, or null), the corresponding
    * persistence implementation is instantiated and configured with the table's information date settings,
    * batch id settings, partitioning scheme, additional partitions, save mode, and read/write options.
    * For transient formats, the temporary directory is resolved from the cache policy and the provided configuration.
    * For the raw format, the `copy.on.driver` write option controls whether files are copied on the driver.
    *
    * @param metaTable        The metastore table definition describing the format and storage options of the table.
    * @param conf             The application configuration, used to resolve temporary directories for transient tables.
    * @param batchId          The identifier of the current batch, written to the batch id column where supported.
    * @param saveModeOverride An optional save mode that takes precedence over the save mode defined in the table definition.
    * @param spark            The implicit Spark session used by the persistence implementation.
    * @return A metastore persistence instance suitable for reading from and writing to the given table.
    */
  def fromMetaTable(metaTable: MetaTable, conf: Config, batchId: Long, saveModeOverride: Option[SaveMode] = None)(implicit spark: SparkSession): MetastorePersistence = {
    val saveModeOpt = saveModeOverride.orElse(metaTable.saveModeOpt)

    metaTable.format match {
      case DataFormat.Parquet(path, partitionInfo) =>
        new MetastorePersistenceParquet(
          path, metaTable.infoDateColumn, metaTable.infoDateFormat, metaTable.batchIdColumn, batchId, partitionInfo, metaTable.partitionScheme, metaTable.additionalPartitions, saveModeOpt, metaTable.readOptions, metaTable.writeOptions
        )
      case DataFormat.Delta(query, partitionInfo) =>
        new MetastorePersistenceDelta(
          query, metaTable.infoDateColumn, metaTable.infoDateFormat, metaTable.batchIdColumn, batchId, partitionInfo, metaTable.partitionScheme, metaTable.additionalPartitions, saveModeOpt, metaTable.readOptions, metaTable.writeOptions
        )
      case DataFormat.Iceberg(table, location) =>
        new MetastorePersistenceIceberg(
          table, location, metaTable.description, metaTable.infoDateColumn, metaTable.batchIdColumn, batchId, metaTable.partitionScheme, metaTable.additionalPartitions, saveModeOpt, metaTable.writeOptions, metaTable.tableProperties
        )
      case DataFormat.Raw(path) =>
        val writeOnDriverOpt = metaTable.writeOptions.get("copy.on.driver").map(_.toBoolean)
        new MetastorePersistenceRaw(path, metaTable.infoDateColumn, metaTable.infoDateFormat, metaTable.partitionScheme, metaTable.additionalPartitions, saveModeOpt, writeOnDriverOpt)
      case DataFormat.TransientEager(cachePolicy)             =>
        new MetastorePersistenceTransientEager(TransientTableManager.getTempDirectory(cachePolicy, conf), metaTable.name, cachePolicy)
      case DataFormat.Transient(cachePolicy) =>
        new MetastorePersistenceTransient(TransientTableManager.getTempDirectory(cachePolicy, conf), metaTable.name, cachePolicy)
      case DataFormat.Null() =>
        new MetastorePersistenceNull()
    }
  }

  /**
    * Adds additional partition columns to the given DataFrame.
    *
    * @param df                   The DataFrame to which the additional partition columns will be added.
    * @param additionalPartitions A string representing the additional partition columns and their values.
    * @return A DataFrame with the additional partition columns added.
    */
  def addAdditionalPartitionColumns(df: DataFrame, additionalPartitions: String): DataFrame = {
    val additionalPartitionValues = getPartitionColumnValues(additionalPartitions)

    if (additionalPartitionValues.isEmpty) {
      df
    } else {
      additionalPartitionValues.foldLeft(df) { case (dfAcc, (colName, colValue)) =>
        if (dfAcc.schema.fields.exists(_.name.equalsIgnoreCase(colName))) {
          log.warn(s"Partition column $colName is duplicated in data itself. It will be rewritten with $colName = '$colValue'")
        }
        val isNumeric = colValue.nonEmpty && colValue.forall(c => c >= '0' && c <= '9')
        if (isNumeric) {
          dfAcc.withColumn(colName, lit(colValue).cast(IntegerType))
        } else {
          dfAcc.withColumn(colName, lit(colValue).cast(StringType))
        }
      }
    }
  }

  /**
    * Converts paths in form of "a=1/b=2" into the list of columns: Seq("a", "b")
    * @param partitionPath A partition path
    * @return A list of columns
    */
  def getPartitionColumns(partitionPath: String): Seq[String] = {
    if (partitionPath == null) {
      Seq.empty[String]
    } else {
      partitionPath
        .split('/')
        .toSeq
        .map(_.trim)
        .filter(segment => segment.nonEmpty && segment.contains("="))
        .map(segment => segment.substring(0, segment.indexOf('=')).trim)
        .filter(_.nonEmpty)
    }
  }

  /**
    * Converts paths in form of "a=1/b=2" into the list of columns and its values: Seq(("a", "1"), ("b", "2"))
    * @param partitionPath A partition path
    * @return A list of column and value pairs
    */
  def getPartitionColumnValues(partitionPath: String): Seq[(String, String)] = {
    if (partitionPath == null) {
      Seq.empty[(String, String)]
    } else {
      partitionPath
        .split('/')
        .toSeq
        .map(_.trim)
        .filter(segment => segment.nonEmpty && segment.contains("="))
        .map { segment =>
          val idx = segment.indexOf('=')
          val columnName = segment.substring(0, idx).trim
          val columnValue = segment.substring(idx + 1).trim
          (columnName, columnValue)
        }
        .filter { case (columnName, _) => columnName.nonEmpty }
    }
  }
}
