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

import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DateType, StringType, TimestampType}
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api.{CatalogTable, PartitionScheme}
import za.co.absa.pramen.core.metastore.MetaTableStats
import za.co.absa.pramen.core.metastore.model.HiveConfig
import za.co.absa.pramen.core.metastore.peristence.MetastorePersistence.getPartitionColumns
import za.co.absa.pramen.core.utils.CatalogUtils
import za.co.absa.pramen.core.utils.hive.QueryExecutor

import java.sql.Date
import java.time.LocalDate

class MetastorePersistenceIceberg(table: CatalogTable,
                                  location: Option[String],
                                  description: String,
                                  infoDateColumn: String,
                                  batchIdColumn: String,
                                  batchId: Long,
                                  partitionScheme: PartitionScheme,
                                  additionalPartitions: String,
                                  saveModeOpt: Option[SaveMode],
                                  writeOptions: Map[String, String],
                                  tableProperties: Map[String, String]
                                 )(implicit spark: SparkSession) extends MetastorePersistence {

  import MetastorePersistenceIceberg._
  import MetastorePersistenceIcebergOps._

  private val log = LoggerFactory.getLogger(this.getClass)

  override def loadTable(infoDateFrom: Option[LocalDate], infoDateTo: Option[LocalDate]): DataFrame = {
    spark.table(table.getFullTableName)
      .filter(getFilter(infoDateFrom, infoDateTo))
  }

  override def saveTable(infoDate: LocalDate, df: DataFrame, numberOfRecordsEstimate: Option[Long]): MetaTableStats = {
    val fullTableName = table.getFullTableName
    val dfToSave = addPartitionColumn(infoDate, df)

    val (isAppend, operationStr) = saveModeOpt match {
      case Some(SaveMode.Append) => (true, "Appending to")
      case _ => (false, "Writing to")
    }

    val writerOptionsWithAdditionalMetadata = writeOptions ++ Map(
      s"snapshot-property.$infoDateColumn" -> infoDate.toString,
      s"snapshot-property.$batchIdColumn" -> batchId.toString
    )

    val tableExists = CatalogUtils.doesTableExist(table)

    if (tableExists) {
      log.info(s"$operationStr to table $fullTableName...")
      if (isAppend) {
        appendToTable(dfToSave, fullTableName, writerOptionsWithAdditionalMetadata)
      } else {
        if (partitionScheme == PartitionScheme.Overwrite) {
          overwriteFullTable(dfToSave, fullTableName, writerOptionsWithAdditionalMetadata)
        } else {
          if (additionalPartitions.nonEmpty) {
            val condition = getWhereConditionFilterForPartition(additionalPartitions)

            overwriteWithCondition(col(infoDateColumn) === Date.valueOf(infoDate) && condition, dfToSave, fullTableName, writerOptionsWithAdditionalMetadata)
          } else {
            overwriteWithCondition(col(infoDateColumn) === Date.valueOf(infoDate), dfToSave, fullTableName, writerOptionsWithAdditionalMetadata)
          }
        }
      }
    } else {
      log.info(s"Creating Iceberg table ${table.getFullTableName}...")
      val additionalPartitionColumns = getPartitionColumns(additionalPartitions)
      createIcebergTable(dfToSave, fullTableName, infoDateColumn, location, description, partitionScheme, additionalPartitionColumns, tableProperties, writerOptionsWithAdditionalMetadata)
    }

    getStats(infoDate, onlyForCurrentBatchId = false)
  }

  override def getStats(infoDate: LocalDate, onlyForCurrentBatchId: Boolean): MetaTableStats = {
    val df = loadTable(Option(infoDate), Option(infoDate))

    if (onlyForCurrentBatchId && df.schema.exists(_.name.equalsIgnoreCase(batchIdColumn))) {
      val batchCount = df.filter(col(batchIdColumn) === batchId).count()
      val countAll = df.count()

      MetaTableStats(Option(countAll), Option(batchCount))
    } else {
      val countAll = df.count()

      MetaTableStats(Option(countAll))
    }
  }

  override def createOrUpdateHiveTable(infoDate: LocalDate,
                                       hiveTableName: String,
                                       queryExecutor: QueryExecutor,
                                       hiveConfig: HiveConfig): Unit = {
    throw new UnsupportedOperationException("Iceberg only operates on tables in a catalog. Separate Hive options are not supported.")
  }

  override def repairHiveTable(hiveTableName: String,
                               queryExecutor: QueryExecutor,
                               hiveConfig: HiveConfig): Unit = {
    throw new UnsupportedOperationException("Iceberg only operates on tables in a catalog. Separate Hive options are not supported.")
  }

  override def isRepartitioningSupported: Boolean = partitionScheme != PartitionScheme.NotPartitioned

  override def repartitionPhase1(infoDateDataColumn: String, infoDateDataFormat: String, infoDateFrom: LocalDate, infoDateTo: LocalDate, outputInfoDate: LocalDate): Unit = {
     if (infoDateColumn.equalsIgnoreCase(infoDateDataColumn))
       throw new IllegalArgumentException(s"Cannot repartition a table if the metastore info date column is the same as the data info date column ($infoDateDataColumn)")

    if (partitionScheme == PartitionScheme.Overwrite)
      throw new IllegalArgumentException(s"Repartitioning is not supported for this partition scheme: ${partitionScheme.getClass.getSimpleName}")

    val fullTableName = table.getFullTableName
    val df = spark.table(fullTableName)
      .filter(getFilter(Some(outputInfoDate), Some(outputInfoDate)))

    val dataInfoDateType = df.schema.fields
      .find(_.name.equalsIgnoreCase(infoDateDataColumn))
      .map(_.dataType)
      .getOrElse(StringType)

    val castExpression = dataInfoDateType match {
      case _: DateType      => col(infoDateDataColumn)
      case _: TimestampType => col(infoDateDataColumn).cast(DateType)
      case _                => to_date(col(infoDateDataColumn).cast(StringType), infoDateDataFormat)
    }

    log.info(s"Running Iceberg repartitioning: UPDATE $fullTableName SET $infoDateColumn = CAST($infoDateDataColumn AS DATE) " +
      s"WHERE $infoDateColumn = '$outputInfoDate' AND $infoDateDataColumn >= '$infoDateFrom' AND $infoDateDataColumn <= '$infoDateTo'")

    val dfToWrite = df.withColumn(infoDateColumn, castExpression)

    writeRepartitionedDf(dfToWrite, fullTableName, infoDateColumn, infoDateFrom, infoDateTo, writeOptions)
  }

  override def repartitionPhase2(infoDateDataColumn: String, infoDateDataFormat: String, infoDateFrom: LocalDate, infoDateTo: LocalDate, outputInfoDate: LocalDate): Unit = {
    if (infoDateColumn.equalsIgnoreCase(infoDateDataColumn))
      throw new IllegalArgumentException(s"Cannot repartition a table if the metastore info date column is the same as the data info date column ($infoDateDataColumn)")
  }

  def getFilter(infoDateFrom: Option[LocalDate], infoDateTo: Option[LocalDate]): Column = {
    if (partitionScheme == PartitionScheme.Overwrite) {
      if (infoDateFrom.isDefined || infoDateTo.isDefined) {
        log.warn(s"Date filter is ignored when the partition scheme is 'Overwrite' for '${table.getFullTableName}'.")
      }
      lit(true)
    } else {
      (infoDateFrom, infoDateTo) match {
        case (None, None) => log.warn(s"Reading '${table.getFullTableName}' without filters. This can have performance impact."); lit(true)
        case (Some(from), None) => col(infoDateColumn) >= lit(Date.valueOf(from))
        case (None, Some(to)) => col(infoDateColumn) <= lit(Date.valueOf(to))
        case (Some(from), Some(to)) => col(infoDateColumn) >= lit(Date.valueOf(from)) && col(infoDateColumn) <= lit(Date.valueOf(to))
      }
    }
  }

  def addPartitionColumn(infoDate: LocalDate, df: DataFrame): DataFrame = {
    partitionScheme match {
      case PartitionScheme.NotPartitioned =>
        df.drop(infoDateColumn)
          .select(lit(Date.valueOf(infoDate)).as(infoDateColumn) +: df.columns.map(col): _*)
      case _ =>
        if (additionalPartitions.isEmpty)
          df.withColumn(infoDateColumn, lit(Date.valueOf(infoDate)))
        else {
          MetastorePersistence.addAdditionalPartitionColumns(df.withColumn(infoDateColumn, lit(Date.valueOf(infoDate))), additionalPartitions)
        }
    }
  }
}

object MetastorePersistenceIceberg {
  private val log = LoggerFactory.getLogger(this.getClass.getName.stripSuffix("$"))

  def addGeneratedColumnPartition(table: String,
                                  infoDateColumn: String,
                                  partitionScheme: PartitionScheme)(implicit spark: SparkSession): Unit = {
    val sqls = getAddGeneratedPartitionColumnSql(table, infoDateColumn, partitionScheme)

    sqls.foreach { sql =>
      log.info(s"Executing: $sql")
      spark.sql(sql).count()
    }
  }

  def getAddGeneratedPartitionColumnSql(table: String,
                                        infoDateColumn: String,
                                        partitionScheme: PartitionScheme): Seq[String] = {
    partitionScheme match {
      case PartitionScheme.PartitionByMonth(_, _) =>
        Seq(
          s"""ALTER TABLE $table ADD PARTITION FIELD year($infoDateColumn)""",
          s"""ALTER TABLE $table ADD PARTITION FIELD month($infoDateColumn)"""
        )
      case PartitionScheme.PartitionByYearMonth(_) =>
        throw new UnsupportedOperationException(s"Partition scheme $partitionScheme is not supported by Iceberg.")
      case PartitionScheme.PartitionByYear(_) =>
        Seq(s"""ALTER TABLE $table ADD PARTITION FIELD year($infoDateColumn)""")
      case _ =>
        throw new UnsupportedOperationException(s"Partition scheme $partitionScheme is not supported for adding generated columns.")
    }
  }

  private[core] def getWhereConditionFilterForPartition(additionalPartitions: String): Column = {
    if (additionalPartitions.nonEmpty) {
      additionalPartitions.split('/').filter(_.nonEmpty).map{ expr =>
        // Split only on the first '=' so that the value is preserved verbatim (including any
        // trailing or embedded '=' characters), matching how partition values are written.
        val tokens = expr.split("=", 2)
        if (tokens.length < 2 || tokens(1).isEmpty) {
          throw new IllegalArgumentException(s"Invalid partition path syntax: '$expr' in additional_partitions='$additionalPartitions'")
        }
        val (column, value) = (tokens(0), tokens(1))
        val isNumeric = value.nonEmpty && value.forall(c => c >= '0' && c <= '9')
        if (isNumeric) {
          col(column) === lit(value.toInt)
        } else {
          col(column) === lit(value)
        }
      }.reduce(_ && _)
    } else {
      lit(true)
    }
  }
}
