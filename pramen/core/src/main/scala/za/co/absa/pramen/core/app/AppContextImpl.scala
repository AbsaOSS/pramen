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

package za.co.absa.pramen.core.app

import com.typesafe.config.Config
import org.apache.spark.sql.SparkSession
import za.co.absa.pramen.api.MetadataManager
import za.co.absa.pramen.api.lock.TokenLockFactory
import za.co.absa.pramen.bulkload.{BulkLoadStateManager, BulkLoadStateManagerNull}
import za.co.absa.pramen.core.PramenImpl
import za.co.absa.pramen.core.app.config.{InfoDateConfig, RuntimeConfig}
import za.co.absa.pramen.core.bookkeeper.Bookkeeper
import za.co.absa.pramen.core.journal.Journal
import za.co.absa.pramen.core.lock.TokenLockFactoryAllow
import za.co.absa.pramen.core.metadata.MetadataManagerNull
import za.co.absa.pramen.core.metastore.{Metastore, MetastoreImpl}
import za.co.absa.pramen.core.utils.SparkUtils

import java.util.UUID
import scala.util.control.NonFatal

class AppContextImpl(val appConfig: AppConfig,
                     val bookkeeper: Bookkeeper,
                     val bulkLoadStateManager: BulkLoadStateManager,
                     val tokenLockFactory: TokenLockFactory,
                     val journal: Journal,
                     val metadataManager: MetadataManager,
                     val metastore: Metastore
                    )(implicit spark: SparkSession) extends AppContext {
  protected var closable: AutoCloseable = _
  protected var sparkSessionStopped = false

  override def close(): Unit = synchronized {
    if (closable != null) {
      try {
        bookkeeper.close()
      } finally {
        closable.close()
      }
      closable = null
    }

    if (appConfig.runtimeConfig.stopSparkSession && !sparkSessionStopped) {
      spark.stop()
      sparkSessionStopped = true
    }
  }
}

object AppContextImpl {
  def apply(conf: Config, pipelineId: UUID, batchId: Long)(implicit spark: SparkSession): AppContextImpl = {

    val allowLocalBookkepingStorage = SparkUtils.isDriverRunningOnEdgeNode(SparkUtils.getSparkMaster)
    val appConfig = AppConfig.fromConfig(conf, allowLocalBookkepingStorage)

    val (bookkeeper, tokenLockFactory, journal, metadataManager, bulkLoadStateManager, closable) = Bookkeeper.fromConfig(appConfig.bookkeepingConfig, appConfig.runtimeConfig, batchId)

    val metastore: Metastore = try {
      val metastore0 = MetastoreImpl.fromConfig(conf, appConfig.runtimeConfig, appConfig.infoDateDefaults, bookkeeper, metadataManager, pipelineId, batchId)
      metastore0.detectFormats(conf)
    } catch {
      case NonFatal(ex) =>
        try {
          bookkeeper.close()
        } finally {
          closable.close()
        }
        throw ex
    }

    PramenImpl.instance.asInstanceOf[PramenImpl].setMetadataManager(metadataManager)
    PramenImpl.instance.asInstanceOf[PramenImpl].setWorkflowConfig(conf)
    PramenImpl.instance.asInstanceOf[PramenImpl].setTokenLockFactory(tokenLockFactory)

    val appContext = new AppContextImpl(
      appConfig,
      bookkeeper,
      bulkLoadStateManager,
      tokenLockFactory,
      journal,
      metadataManager,
      metastore
    )

    appContext.closable = closable

    appContext
  }

  def getMock(conf: Config,
              infoDateConfig: InfoDateConfig,
              bookkeeper: Bookkeeper,
              journal: Journal)(implicit spark: SparkSession): AppContextImpl = {
    val appConfig = AppConfig.fromConfig(conf, allowLocalBookkepingStorage = false)

    val metadataManager = new MetadataManagerNull(isPersistenceEnabled = false)
    val runtimeConfig = RuntimeConfig.default

    val metastore: Metastore = MetastoreImpl.fromConfig(conf, runtimeConfig, infoDateConfig, bookkeeper, metadataManager, UUID.randomUUID(), 0L)

    val appContext = new AppContextImpl(
      appConfig,
      bookkeeper,
      new BulkLoadStateManagerNull,
      new TokenLockFactoryAllow,
      journal,
      new MetadataManagerNull(isPersistenceEnabled = false),
      metastore
    )

    appContext.closable = new AutoCloseable {
      override def close(): Unit = { }
    }

    appContext
  }
}
