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

package za.co.absa.pramen.core.integration

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.core.base.SparkTestBase
import za.co.absa.pramen.core.fixtures.{RelationalDbFixture, TempDirFixture, TextComparisonFixture}
import za.co.absa.pramen.core.runner.AppRunner
import za.co.absa.pramen.core.samples.RdbExampleTable
import za.co.absa.pramen.core.utils.{FsUtils, ResourceUtils}

import java.time.LocalDate

class AdditionalPartitionRawLongSuite extends AnyWordSpec with BeforeAndAfterAll with SparkTestBase with TempDirFixture with TextComparisonFixture {
  private val infoDate = LocalDate.of(2021, 2, 18)

  "A pipeline with additional partition" should {
    "support raw format" in {
      withTempDirectory("raw_partitions_test") { tempDir =>
        val fsUtils = new FsUtils(spark.sparkContext.hadoopConfiguration, tempDir)

        fsUtils.writeFile(new Path(tempDir, "landing_file1.csv"), "id,name\n1,John\n2,Jack\n3,Jill\n")
        fsUtils.writeFile(new Path(tempDir, "landing_file2.csv"), "id,name\n4,Mary\n5,Jane\n6,Kate\n")

        val table1BasePath = new Path(tempDir, "table1")
        val table2BasePath = new Path(tempDir, "table2")
        val table1Path = new Path(new Path(new Path(table1BasePath, s"pramen_info_date=$infoDate"), "enceladus_info_version=1"), "country=za")
        val table2Path = new Path(new Path(table2BasePath, s"pramen_info_date=$infoDate"), "enceladus_info_version=1")
        val table2PathNotExist = new Path(new Path(new Path(table2BasePath, s"pramen_info_date=$infoDate"), "enceladus_info_version=1"), "country=za")

        val conf = getConfig(tempDir)
        val exitCode = AppRunner.runPipeline(conf)
        assert(exitCode == 0)

        val fs = table1Path.getFileSystem(spark.sparkContext.hadoopConfiguration)
        assert(fs.exists(table1Path))
        assert(!fs.exists(table2PathNotExist))

        val resultDf1 = spark.read.option("header", "true").csv(table1Path.toString)

        assert(resultDf1.count() == 6)
        assert(resultDf1.schema.fields.head.name.equalsIgnoreCase("id"))
        assert(resultDf1.schema.fields(1).name.equalsIgnoreCase("name"))

        val resultDf2 = spark.read.parquet(table2Path.toString)

        assert(resultDf2.count() == 6)
        assert(resultDf2.schema.fields.head.name.equalsIgnoreCase("id"))
        assert(resultDf2.schema.fields(1).name.equalsIgnoreCase("name"))
        assert(resultDf2.schema.fields(2).name.equalsIgnoreCase("country"))

        val resultBaseDf2 = spark.read.parquet(table2BasePath.toString)
        assert(resultBaseDf2.schema.exists(_.name == "enceladus_info_version"))
        assert(resultBaseDf2.schema.exists(_.name == "country"))
        assert(resultBaseDf2.schema.fields.find(_.name == "enceladus_info_version").get.dataType == IntegerType)
        assert(resultBaseDf2.schema.fields.find(_.name == "country").get.dataType == StringType)
      }
    }
  }

  def getConfig(basePath: String): Config = {
    val configContents = ResourceUtils.getResourceString("/test/config/additional_partition_raw.conf")
    val basePathEscaped = basePath.replace("\\", "\\\\")

    val conf = ConfigFactory.parseString(
      s"""base.path = "$basePathEscaped"
         |pramen.runtime.is.rerun = true
         |pramen.current.date = "$infoDate"
         |$configContents
         |""".stripMargin
    ).withFallback(ConfigFactory.load())
      .resolve()

    conf
  }

}
