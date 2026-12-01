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

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.mockito.Mockito.{mock, when}
import org.scalatest.wordspec.AnyWordSpec
import za.co.absa.pramen.api.{PartitionInfo, PartitionScheme}
import za.co.absa.pramen.core.base.SparkTestBase
import za.co.absa.pramen.core.fixtures.{TempDirFixture, TextComparisonFixture}
import za.co.absa.pramen.core.metastore.peristence.MetastorePersistenceParquet
import za.co.absa.pramen.core.utils.FsUtils

/**
  * This test suite tests only parquet-specific functionality. The general behavior is tested in [[MetastorePersistenceSuite]].
  */
class MetastorePersistenceParquetSuite extends AnyWordSpec with SparkTestBase with TempDirFixture with TextComparisonFixture {
  import spark.implicits._

  private val exampleDf: DataFrame = List(("A", 1), ("B", 2), ("C", 3)).toDF("a", "b")
  private val fsUtils = new FsUtils(spark.sparkContext.hadoopConfiguration, "file:///tmp")

  "writeAndCleanOnFailure()" should {
    "write data to the specific partition folder" in {
      withTempDirectory("metastore_parquet") { tempDir =>
        val outputPath = new Path(tempDir, "partition=10")

        val persistence = new MetastorePersistenceParquet(tempDir, "ignore", "yyyy-MM-dd", "batchid", 0, PartitionInfo.Default, PartitionScheme.PartitionByDay, "", None, Map.empty, Map.empty)

        persistence.writeAndCleanOnFailure(exampleDf, outputPath.toString, fsUtils, SaveMode.Overwrite)

        assert(fsUtils.exists(outputPath))
        assert(fsUtils.getFilesRecursive(outputPath, "*.parquet").nonEmpty)
      }
    }

    "append data when save mode is append" in {
      withTempDirectory("metastore_parquet") { tempDir =>
        val outputPath = new Path(tempDir, "partition=10")

        val persistence = new MetastorePersistenceParquet(tempDir, "ignore", "yyyy-MM-dd", "batchid", 0, PartitionInfo.Default, PartitionScheme.PartitionByDay, "", Some(SaveMode.Append), Map.empty, Map.empty)

        persistence.writeAndCleanOnFailure(exampleDf, outputPath.toString, fsUtils, SaveMode.Append)
        persistence.writeAndCleanOnFailure(exampleDf, outputPath.toString, fsUtils, SaveMode.Append)

        assert(fsUtils.exists(outputPath))
        assert(fsUtils.getFilesRecursive(outputPath, "*.parquet").nonEmpty)

        val df = spark.read.parquet(outputPath.toString)

        assert(df.count() == 6)
      }
    }

    "re-throw on failure" in {
      val df = mock(classOf[DataFrame])

      when(df.write).thenThrow(new RuntimeException("test exception"))

      val persistence = new MetastorePersistenceParquet("dummy", "ignore", "yyyy-MM-dd", "batchid", 0, PartitionInfo.Default, PartitionScheme.PartitionByDay, "", None, Map.empty, Map.empty)

      assertThrows[RuntimeException] {
        persistence.writeAndCleanOnFailure(df, "dummy", fsUtils, SaveMode.Overwrite)
      }
    }

    "clean the empty directory if created" in {
      val df = mock(classOf[DataFrame])

      when(df.write).thenThrow(new RuntimeException("test exception"))

      withTempDirectory("metastore_parquet") { tempDir =>
        val outputPath = new Path(tempDir, "partition=10")

        fsUtils.createDirectoryRecursive(outputPath)

        val persistence = new MetastorePersistenceParquet("dummy", "ignore", "yyyy-MM-dd", "batchid", 0, PartitionInfo.Default, PartitionScheme.PartitionByDay, "", None, Map.empty, Map.empty)

        val ex = intercept[RuntimeException] {
          persistence.writeAndCleanOnFailure(df, outputPath.toString, fsUtils, SaveMode.Overwrite)
        }

        assert(ex.getMessage.contains("test exception"))
        assert(!fsUtils.exists(outputPath))
      }
    }
  }

  "getPartitionColumns" should {
    "return an empty list for null input" in {
      assert(MetastorePersistenceParquet.getPartitionColumns(null).isEmpty)
    }

    "return an empty list for an empty string" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("").isEmpty)
    }

    "return an empty list for a whitespace-only string" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("   ").isEmpty)
    }

    "return an empty list for a path consisting only of slashes" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("///").isEmpty)
    }

    "return an empty list when no segment contains '='" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("path/to/table").isEmpty)
    }

    "return a single column for a single partition segment" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("/a=1/") == Seq("a"))
    }

    "return multiple columns for a nested partition path" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("a=1/b=2") == Seq("a", "b"))
    }

    "preserve the order of partition columns" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("c=3/a=1/b=2") == Seq("c", "a", "b"))
    }

    "ignore segments that do not contain '='" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("path/to/a=1/b=2") == Seq("a", "b"))
    }

    "trim whitespace around segments and column names" in {
      assert(MetastorePersistenceParquet.getPartitionColumns(" a = 1 / b=2 ") == Seq("a", "b"))
    }

    "ignore empty segments caused by leading, trailing or consecutive slashes" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("/a=1//b=2/") == Seq("a", "b"))
    }

    "ignore segments with empty column names" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("=1/b=2") == Seq("b"))
      assert(MetastorePersistenceParquet.getPartitionColumns(" =1/ = 2").isEmpty)
    }

    "use only the part before the first '=' as the column name" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("a=x=y/b==2") == Seq("a", "b"))
    }

    "handle partition segments with empty values" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("a=/b=") == Seq("a", "b"))
    }

    "handle typical date partition paths" in {
      assert(MetastorePersistenceParquet.getPartitionColumns("pramen_info_date=2022-02-18") == Seq("pramen_info_date"))
      assert(MetastorePersistenceParquet.getPartitionColumns("year=2022/month=02/day=18") == Seq("year", "month", "day"))
    }
  }
}
