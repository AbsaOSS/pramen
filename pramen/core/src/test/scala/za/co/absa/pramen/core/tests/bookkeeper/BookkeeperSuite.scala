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

package za.co.absa.pramen.core.tests.bookkeeper

import org.apache.commons.io.FileUtils
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{BeforeAndAfter, BeforeAndAfterAll}
import za.co.absa.pramen.bulkload.{BulkLoadStateManagerJdbc, BulkLoadStateManagerNull}
import za.co.absa.pramen.core.app.config.{HadoopFormat, RuntimeConfig}
import za.co.absa.pramen.core.base.SparkTestBase
import za.co.absa.pramen.core.bookkeeper._
import za.co.absa.pramen.core.fixtures.{MongoDbFixture, RelationalDbFixture, TempDirFixture}
import za.co.absa.pramen.core.journal._
import za.co.absa.pramen.core.lock.{TokenLockFactoryAllow, TokenLockFactoryHadoopPath, TokenLockFactoryJdbc, TokenLockFactoryMongoDb}
import za.co.absa.pramen.core.metadata.{MetadataManagerJdbc, MetadataManagerNull}
import za.co.absa.pramen.core.rdb.{PramenDb, RdbJdbc}
import za.co.absa.pramen.core.reader.model.JdbcConfig
import za.co.absa.pramen.core.utils.UsingUtils
import za.co.absa.pramen.core.{BookkeepingConfigFactory, RuntimeConfigFactory}

import java.nio.file.Paths

class BookkeeperSuite extends AnyWordSpec
  with MongoDbFixture
  with RelationalDbFixture
  with TempDirFixture
  with SparkTestBase
  with BeforeAndAfter
  with BeforeAndAfterAll {

  import za.co.absa.pramen.core.bookkeeper.BookkeeperMongoDb._

  val jdbcConfig: JdbcConfig = JdbcConfig(driver, Some(url), Nil, None, Option(user), Option(password))
  var pramenDb: PramenDb = _

  before {
    if (pramenDb != null) pramenDb.close()
    UsingUtils.using(RdbJdbc(jdbcConfig)) { rdb =>
      rdb.executeDDL("DROP SCHEMA PUBLIC CASCADE;")
    }
    pramenDb = PramenDb(jdbcConfig)

    if (db != null) {
      if (db.doesCollectionExists(collectionName)) {
        db.dropCollection(collectionName)
      }
      if (db.doesCollectionExists(schemaCollectionName)) {
        db.dropCollection(schemaCollectionName)
      }
    }
  }

  override def afterAll(): Unit = {
    if (pramenDb != null) pramenDb.close()
    super.afterAll()
  }

  val runtimeConfig: RuntimeConfig = RuntimeConfigFactory.getDummyRuntimeConfig(
    useLocks = true
  )

  "config factory" should {
    "build bookkeeper, token lock, journal, and closable object for JDBC" in {
      val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
        bookkeepingEnabled = true,
        bookkeepingJdbcConfig = Some(jdbcConfig)
      )

      val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

      assert(bk.isInstanceOf[BookkeeperJdbc])
      assert(tf.isInstanceOf[TokenLockFactoryJdbc])
      assert(journal.isInstanceOf[JournalJdbc])
      assert(metadataManager.isInstanceOf[MetadataManagerJdbc])
      assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerJdbc])
      closable.close()
    }

    "not touch the database when bookkeeping is disabled" in {
      // A URL that cannot be reached: any attempt to open it fails the test.
      val unusedJdbcConfig = JdbcConfig(
        "org.postgresql.Driver",
        Some("jdbc:postgresql://127.0.0.1:1/none"),
        Nil,
        None,
        None,
        None
      )

      val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
        bookkeepingEnabled = false,
        bookkeepingJdbcConfig = Some(unusedJdbcConfig)
      )

      val (bk, _, journal, metadataManager, bulkLoadStateManager, closable) =
        Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

      assert(bk.isInstanceOf[BookkeeperNull])
      assert(journal.isInstanceOf[JournalNull])
      assert(metadataManager.isInstanceOf[MetadataManagerNull])
      assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
      closable.close()
    }

    if (mongoDbExecutable.nonEmpty) {
      "build bookkeeper, token lock, journal, and closable object for MongoDB" in {
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          bookkeepingConnectionString = Some(connectionString),
          bookkeepingDbName = Some(dbName)
        )

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperMongoDb])
        assert(tf.isInstanceOf[TokenLockFactoryMongoDb])
        assert(journal.isInstanceOf[JournalMongoDb])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()
      }
    } else {
      "build bookkeeper, token lock, journal, and closable object for MongoDB" ignore {
        // Skip on incompatible platform
      }
    }

    "build bookkeeper, token lock, journal, and closable object for Hadoop CSV" in {
      withTempDirectory("bk_hadoop") { tempDir =>
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          bookkeepingLocation = Some(tempDir)
        )

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperText])
        assert(tf.isInstanceOf[TokenLockFactoryHadoopPath])
        assert(journal.isInstanceOf[JournalHadoopCsv])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()
      }
    }

    "build bookkeeper, token lock, journal, and closable object for Hadoop Delta Path" in {
      withTempDirectory("bk_hadoop_delta_path") { tempDir =>
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          bookkeepingLocation = Some(tempDir),
          bookkeepingHadoopFormat = HadoopFormat.Delta
        )

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperDeltaPath])
        assert(tf.isInstanceOf[TokenLockFactoryHadoopPath])
        assert(journal.isInstanceOf[JournalHadoopDeltaPath])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()
      }
    }

    "build bookkeeper, token lock, journal, and closable object for Hadoop Delta Table without a location" in {
      withTempDirectory("bk_hadoop_delta_path") { tempDir =>
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          deltaDatabase = None,
          deltaTablePrefix = Some("my_tbl1"),
          bookkeepingHadoopFormat = HadoopFormat.Delta
        )

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl1bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl1schemas").toFile)

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperDeltaTable])
        assert(tf.isInstanceOf[TokenLockFactoryAllow])
        assert(journal.isInstanceOf[JournalHadoopDeltaTable])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl1bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl1schemas").toFile)
      }
    }

    "build bookkeeper, token lock, journal, and closable object for Hadoop Delta Table with location" in {
      withTempDirectory("bk_hadoop_delta_path") { tempDir =>
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          deltaDatabase = None,
          deltaTablePrefix = Some("my_tbl2"),
          bookkeepingLocation = Some(tempDir),
          bookkeepingHadoopFormat = HadoopFormat.Delta
        )

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl2bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl2schemas").toFile)

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperDeltaTable])
        assert(tf.isInstanceOf[TokenLockFactoryHadoopPath])
        assert(journal.isInstanceOf[JournalHadoopDeltaTable])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl2bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl2schemas").toFile)
      }
    }

    "build bookkeeper, token lock, journal, and closable object for Hadoop Delta Table with temp dir" in {
      withTempDirectory("bk_hadoop_delta_path") { tempDir =>
        val bookkeepingConfig = BookkeepingConfigFactory.getDummyBookkeepingConfig(
          bookkeepingEnabled = true,
          deltaDatabase = None,
          deltaTablePrefix = Some("my_tbl3"),
          temporaryDirectory = Some(tempDir),
          bookkeepingHadoopFormat = HadoopFormat.Delta
        )

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl3bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl3schemas").toFile)

        val (bk, tf, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(bookkeepingConfig, runtimeConfig, 0L)

        assert(bk.isInstanceOf[BookkeeperDeltaTable])
        assert(tf.isInstanceOf[TokenLockFactoryHadoopPath])
        assert(journal.isInstanceOf[JournalHadoopDeltaTable])
        assert(metadataManager.isInstanceOf[MetadataManagerNull])
        assert(bulkLoadStateManager.isInstanceOf[BulkLoadStateManagerNull])
        closable.close()

        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl3bookkeeping").toFile)
        FileUtils.deleteDirectory(Paths.get("spark-warehouse", "my_tbl3schemas").toFile)
      }
    }
  }


}
