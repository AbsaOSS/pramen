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

package za.co.absa.pramen.core.metastore.persistence

import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.api.{DataFormat, PartitionInfo, PartitionScheme, Query}
import za.co.absa.pramen.core.base.SparkTestBase
import za.co.absa.pramen.core.fixtures.{TempDirFixture, TextComparisonFixture}
import za.co.absa.pramen.core.metastore.peristence.{MetastorePersistence, MetastorePersistenceDelta}
import za.co.absa.pramen.core.mocks.MetaTableFactory
import za.co.absa.pramen.core.utils.SparkUtils

import java.time.LocalDate
import scala.util.Random

class MetastorePersistenceDeltaSuite extends AnyWordSpec with SparkTestBase with TempDirFixture with TextComparisonFixture {
  import spark.implicits._

  "getWhereConditionForOverwrite" should {
    "do nothing if additional partitions is empty" in {
      assert(MetastorePersistenceDelta.getWhereConditionForOverwrite("") == "")
    }

    "add a where condition" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2/country=za")
      assert(actual == " AND info_version = 2 AND country = 'za'")
    }

    "add support for equals sign" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2=2")
      assert(actual == " AND info_version = '2=2'")
    }

    "add support for equals sign at the end" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2=2=")
      assert(actual == " AND info_version = '2=2='")
    }

    "add support for single quote sign" in {
      val actual = MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=O'Brien")
      assert(actual == " AND info_version = 'O''Brien'")
    }

    "throw an exception on invalid additionalPartitons syntax" in {
      val ex = intercept[IllegalArgumentException] {
        MetastorePersistenceDelta.getWhereConditionForOverwrite("/")
      }
      assert(ex.getMessage.contains("Invalid partition path syntax in additional_partitions='/'"))
    }

    "throw an exception on incorrect partition syntax" in {
      val ex = intercept[IllegalArgumentException] {
        MetastorePersistenceDelta.getWhereConditionForOverwrite("info_version=2/country")
      }

      assert(ex.getMessage.contains("Invalid partition path syntax: 'country' in additional_partitions='info_version=2/country'"))
    }
  }

  "saveTable" should {
    "support inner partitions for tables partitioned by generated columns" in {
      val expected1 =
        """[ {
          |  "a" : "A",
          |  "b" : 1,
          |  "info_date" : "2021-10-12",
          |  "year_month" : "2021-10",
          |  "enceladus_info_version" : 1
          |}, {
          |  "a" : "B",
          |  "b" : 2,
          |  "info_date" : "2021-10-12",
          |  "year_month" : "2021-10",
          |  "enceladus_info_version" : 1
          |}, {
          |  "a" : "C",
          |  "b" : 3,
          |  "info_date" : "2021-10-12",
          |  "year_month" : "2021-10",
          |  "enceladus_info_version" : 1
          |} ]""".stripMargin

      val tableName = "mt_iceberg_part_table6" + Math.abs(Random.nextInt()).toString
      val mt = getDeltaMtPersistence(Query.Table(tableName), PartitionScheme.PartitionByYearMonth("year_month"), additionalPartitions = "enceladus_info_version=1")
      val infoDate = LocalDate.of(2021, 10, 12)
      val df = List(("A", 1), ("B", 2), ("C", 3)).toDF("a", "b")

      mt.saveTable(infoDate, df, Some(3))

      val df1 = mt.loadTable(Some(infoDate), Some(infoDate))

      val actual1 = SparkUtils.dataFrameToJson(df1.orderBy("a"))

      compareText(actual1, expected1)
    }
  }

  def getDeltaMtPersistence(query: Query,
                            partitionScheme: PartitionScheme = PartitionScheme.PartitionByDay,
                            additionalPartitions: String = ""): MetastorePersistence = {
    val mt = MetaTableFactory.getDummyMetaTable(name = "table1",
      format = DataFormat.Delta(query, PartitionInfo.Default),
      partitionScheme = partitionScheme,
      additionalPartitions = additionalPartitions,
      infoDateColumn = "info_date"
    )

    spark.sql(s"DROP TABLE IF EXISTS ${query.query}").count()

    MetastorePersistence.fromMetaTable(mt, null, batchId = 0)
  }
}
