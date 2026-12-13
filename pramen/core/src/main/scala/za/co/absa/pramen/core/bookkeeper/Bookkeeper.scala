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

package za.co.absa.pramen.core.bookkeeper

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api.MetadataManager
import za.co.absa.pramen.api.lock.TokenLockFactory
import za.co.absa.pramen.bulkload.{BulkLoadStateManager, BulkLoadStateManagerJdbc, BulkLoadStateManagerNull}
import za.co.absa.pramen.core.app.config.{BookkeeperConfig, HadoopFormat, RuntimeConfig}
import za.co.absa.pramen.core.bookkeeper.model.DataAvailability
import za.co.absa.pramen.core.journal._
import za.co.absa.pramen.core.lock._
import za.co.absa.pramen.core.metadata.{MetadataManagerDynamoDb, MetadataManagerJdbc, MetadataManagerNull}
import za.co.absa.pramen.core.model.DataChunk
import za.co.absa.pramen.core.mongo.MongoDbConnection
import za.co.absa.pramen.core.rdb.PramenDb

import java.time.LocalDate

/**
  * A bookkeeper is responsible for querying and updating state of all tables related to an ingestion pipeline.
  */
trait Bookkeeper extends AutoCloseable {
  val bookkeepingEnabled: Boolean

  def getLatestProcessedDate(table: String, until: Option[LocalDate] = None): Option[LocalDate]

  def getLatestDataChunk(table: String, infoDate: LocalDate): Option[DataChunk]

  def getDataChunks(table: String, infoDate: LocalDate, batchId: Option[Long]): Seq[DataChunk]

  def getDataChunksCount(table: String, dateBeginOpt: Option[LocalDate], dateEndOpt: Option[LocalDate]): Long

  def getDataAvailability(table: String, dateBegin: LocalDate, dateEnd: LocalDate): Seq[DataAvailability]

  def getLatestSchema(table: String, until: LocalDate): Option[(StructType, LocalDate)]

  /**
    * Deletes tables matching the given wildcard pattern. The wildcard pattern is expected
    * according to this syntax: 'my_table_prefix_*'. Only '*' is supported at the moment.
    *
    * The method deletes just the metadata about selected tables in every bookkeeping table except
    * journal, which is used for logging only.
    *
    * @param tableWithWildcard A string representing the name or pattern of the tables
    *                          to be deleted.
    * @return A sequence of strings representing the names of the tables that were successfully deleted.
    */
  def deleteTable(tableWithWildcard: String): Seq[String]

  private[pramen] def setRecordCount(table: String,
                                     infoDate: LocalDate,
                                     inputRecordCount: Long,
                                     outputRecordCount: Long,
                                     appendedRecordCount: Option[Long],
                                     jobStarted: Long,
                                     jobFinished: Long,
                                     isTableTransient: Boolean): Unit

  private[pramen] def saveSchema(table: String, infoDate: LocalDate, schema: StructType): Unit

  private[pramen] def getOffsetManager: OffsetManager
}

object Bookkeeper {
  private val log = LoggerFactory.getLogger(this.getClass.getName.stripSuffix("$"))

  def fromConfig(bookkeepingConfig: BookkeeperConfig,
                 runtimeConfig: RuntimeConfig,
                 batchId: Long)
                (implicit spark: SparkSession): (Bookkeeper, TokenLockFactory, Journal, MetadataManager, BulkLoadStateManager, AutoCloseable) = {
    val mongoDbConnection = bookkeepingConfig.bookkeepingConnectionString.map { url =>
      MongoDbConnection.getConnection(url, bookkeepingConfig.bookkeepingDbName.get)
    }

    val hasBookkeepingJdbc = bookkeepingConfig.bookkeepingJdbcConfig.exists(_.primaryUrl.isDefined)
    val hasBookkeepingDynamoDb = bookkeepingConfig.dynamoDbRegion.isDefined

    // Do not open a database connection when bookkeeping is disabled: every consumer below
    // is skipped in that case, and a configured JDBC URL must not make the run depend on the DB.
    val dbOpt = if (hasBookkeepingJdbc && bookkeepingConfig.bookkeepingEnabled) {
      val jdbcConfig = bookkeepingConfig.bookkeepingJdbcConfig.get
      val syncDb = PramenDb(jdbcConfig)
      Option(syncDb)
    } else None

    val tokenFactory = if (runtimeConfig.useLocks && bookkeepingConfig.bookkeepingEnabled) {
      if (hasBookkeepingJdbc) {
        log.info(s"Using RDB for lock management.")
        new TokenLockFactoryJdbc(dbOpt.get.slickDb, dbOpt.get.slickProfile)
      } else if (hasBookkeepingDynamoDb) {
        val tablePrefix = bookkeepingConfig.dynamoDbTablePrefix.getOrElse(BookkeeperDynamoDb.DEFAULT_TABLE_PREFIX)
        log.info(s"Using DynamoDB for lock management in region '${bookkeepingConfig.dynamoDbRegion.get}' with table prefix '$tablePrefix'")
        TokenLockFactoryDynamoDb.builder
          .withRegion(bookkeepingConfig.dynamoDbRegion.get)
          .withTablePrefix(tablePrefix)
          .withTableArn(bookkeepingConfig.dynamoDbTableArn)
          .build()
      } else {
        mongoDbConnection match {
          case Some(connection) =>
            log.info(s"Using MongoDB for lock management.")
            new TokenLockFactoryMongoDb(connection)
          case None =>
            val path = bookkeepingConfig.bookkeepingLocation.orElse(bookkeepingConfig.temporaryDirectory)
            path match {
              case Some(path) =>
                val lockPath = new Path(path, "locks")
                log.info(s"Using HadoopFS for lock management at $lockPath")
                new TokenLockFactoryHadoopPath(spark.sparkContext.hadoopConfiguration, lockPath.toString)
              case None =>
                log.warn(s"Locking is DISABLED.")
                new TokenLockFactoryAllow
            }
        }
      }
    } else {
      log.warn(s"Locking is DISABLED.")
      new TokenLockFactoryAllow
    }

    val bookkeeper = if (!bookkeepingConfig.bookkeepingEnabled) {
      log.info(s"Bookkeeping is DISABLED. Updates won't be tracked")
      new BookkeeperNull()
    } else if (hasBookkeepingJdbc) {
      BookkeeperJdbc.fromPramenDb(dbOpt.get, batchId)
    } else if (hasBookkeepingDynamoDb) {
      val tablePrefix = bookkeepingConfig.dynamoDbTablePrefix.getOrElse(BookkeeperDynamoDb.DEFAULT_TABLE_PREFIX)
      log.info(s"Using DynamoDB for bookkeeping in region '${bookkeepingConfig.dynamoDbRegion.get}' with table prefix '$tablePrefix'")
      BookkeeperDynamoDb.builder
        .withRegion(bookkeepingConfig.dynamoDbRegion.get)
        .withBatchId(batchId)
        .withTablePrefix(tablePrefix)
        .withTableArn(bookkeepingConfig.dynamoDbTableArn)
        .build()
    } else {
      mongoDbConnection match {
        case Some(connection) =>
          log.info(s"Using MongoDB for bookkeeping.")
          new BookkeeperMongoDb(connection, batchId)
        case None =>
          bookkeepingConfig.bookkeepingHadoopFormat match {
            case HadoopFormat.Text =>
              val path = bookkeepingConfig.bookkeepingLocation.get
              log.info(s"Using Hadoop (CSV for records, JSON for schemas) for bookkeeping at $path")
              new BookkeeperText(path, batchId)
            case HadoopFormat.Delta =>
              bookkeepingConfig.deltaTablePrefix match {
                case Some(tablePrefix) =>
                  val fullTableName = BookkeeperDeltaTable.getFullTableName(bookkeepingConfig.deltaDatabase, tablePrefix, "*")
                  log.info(s"Using Delta Lake managed table '$fullTableName' for bookkeeping.")
                  new BookkeeperDeltaTable(bookkeepingConfig.deltaDatabase, tablePrefix, batchId)
                case None =>
                  val path = bookkeepingConfig.bookkeepingLocation.get
                  log.info(s"Using Delta Lake for bookkeeping at $path")
                  new BookkeeperDeltaPath(path, batchId)
              }
          }
      }
    }

    val journal: Journal = if (!bookkeepingConfig.bookkeepingEnabled) {
      log.info(s"The journal is DISABLED.")
      new JournalNull()
    } else if (hasBookkeepingJdbc) {
      log.info(s"Using RDB to keep journal of executed jobs.")
      new JournalJdbc(dbOpt.get.slickDb, dbOpt.get.slickProfile)
    } else if (hasBookkeepingDynamoDb) {
      val tablePrefix = bookkeepingConfig.dynamoDbTablePrefix.getOrElse(JournalDynamoDB.DEFAULT_TABLE_PREFIX)
      log.info(s"Using DynamoDB for journal in region '${bookkeepingConfig.dynamoDbRegion.get}' with table prefix '$tablePrefix'")
      JournalDynamoDB.builder
        .withRegion(bookkeepingConfig.dynamoDbRegion.get)
        .withTablePrefix(tablePrefix)
        .withTableArn(bookkeepingConfig.dynamoDbTableArn)
        .build()
    } else {
      mongoDbConnection match {
        case Some(connection) =>
          log.info(s"Using MongoDB to keep journal of executed jobs.")
          new JournalMongoDb(connection)
        case None =>
          bookkeepingConfig.bookkeepingHadoopFormat match {
            case HadoopFormat.Text =>
              val path = bookkeepingConfig.bookkeepingLocation.get + "/journal"
              log.info(s"Using HadoopFS to keep journal of executed jobs at $path")
              new JournalHadoopCsv(path)
            case HadoopFormat.Delta =>
              bookkeepingConfig.deltaTablePrefix match {
                case Some(tablePrefix) =>
                  val journalTableName = JournalHadoopDeltaTable.getFullTableName(bookkeepingConfig.deltaDatabase, tablePrefix, "journal")
                  val executionsTableName = JournalHadoopDeltaTable.getFullTableName(bookkeepingConfig.deltaDatabase, tablePrefix, "executions")
                  log.info(s"Using Delta Lake managed table '$journalTableName' and '$executionsTableName' for the journal.")
                  new JournalHadoopDeltaTable(bookkeepingConfig.deltaDatabase, tablePrefix)
                case None =>
                  val journalPath = bookkeepingConfig.bookkeepingLocation.get + "/journal"
                  val executionsPath = bookkeepingConfig.bookkeepingLocation.get + "/executions"
                  log.info(s"Using Delta Lake for the journal at '$journalPath' and '$executionsPath'")
                  new JournalHadoopDeltaPath(journalPath, executionsPath)
              }
          }

      }
    }

    val metadataManager = if (!bookkeepingConfig.bookkeepingEnabled) {
      log.info(s"The custom metadata persistence is DISABLED.")
      new MetadataManagerNull(isPersistenceEnabled = false)
    } else if (hasBookkeepingJdbc) {
      log.info(s"Using RDB to keep custom metadata.")
      new MetadataManagerJdbc(dbOpt.get.slickDb, dbOpt.get.slickProfile)
    } else if (hasBookkeepingDynamoDb) {
      val tablePrefix = bookkeepingConfig.dynamoDbTablePrefix.getOrElse(MetadataManagerDynamoDb.DEFAULT_TABLE_PREFIX)
      log.info(s"Using DynamoDB for metadata in region '${bookkeepingConfig.dynamoDbRegion.get}' with table prefix '$tablePrefix'")
      MetadataManagerDynamoDb.builder
        .withRegion(bookkeepingConfig.dynamoDbRegion.get)
        .withTablePrefix(tablePrefix)
        .withTableArn(bookkeepingConfig.dynamoDbTableArn)
        .build()
    } else {
      log.info(s"The custom metadata management is not supported.")
      new MetadataManagerNull(isPersistenceEnabled = true)
    }

    val bulkLoadStateManager = if (hasBookkeepingJdbc && bookkeepingConfig.bookkeepingEnabled) {
      new BulkLoadStateManagerJdbc(dbOpt.get.slickDb, dbOpt.get.slickProfile)
    } else {
      new BulkLoadStateManagerNull
    }

    val closable = new AutoCloseable {
      override def close(): Unit = {
        mongoDbConnection.foreach(_.close())
        dbOpt.foreach(_.close())
        tokenFactory.close()
        journal.close()
        metadataManager.close()
      }
    }

    (bookkeeper, tokenFactory, journal, metadataManager, bulkLoadStateManager, closable)
  }
}
