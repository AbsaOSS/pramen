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

package za.co.absa.pramen.core.runner

import com.typesafe.config.{Config, ConfigValueFactory}
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory
import za.co.absa.pramen.api.jobdef.Schedule
import za.co.absa.pramen.bulkload.BulkLoadDateUtils
import za.co.absa.pramen.core.PramenImpl
import za.co.absa.pramen.core.app.config.{HookConfig, RuntimeConfig}
import za.co.absa.pramen.core.app.{AppContext, AppContextImpl}
import za.co.absa.pramen.core.config.Keys.LOG_EXECUTOR_NODES
import za.co.absa.pramen.core.exceptions.ValidationException
import za.co.absa.pramen.core.metastore.peristence.{TransientJobManager, TransientTableManager}
import za.co.absa.pramen.core.pipeline._
import za.co.absa.pramen.core.runner.jobrunner.{ConcurrentJobRunner, ConcurrentJobRunnerImpl}
import za.co.absa.pramen.core.runner.orchestrator.OrchestratorImpl
import za.co.absa.pramen.core.runner.repartitioner.{JobRepartitioner, JobRepartitionerImpl, JobRepartitionerNull}
import za.co.absa.pramen.core.runner.task.{TaskRunner, TaskRunnerMultithreaded}
import za.co.absa.pramen.core.state.{PipelineState, PipelineStateImpl, SystemExitCatcherSecurityManager}
import za.co.absa.pramen.core.utils.Emoji._
import za.co.absa.pramen.core.utils.{BuildPropertyUtils, JvmUtils, ResourceUtils}

import scala.util.{Failure, Success, Try}

object AppRunner {
  val ERROR_CODE_MAJOR_FAILURE = 2
  val ERROR_CODE_FAILURE = 1
  private var bannerShown = false

  private val log = LoggerFactory.getLogger(this.getClass.getName.stripSuffix("$"))

  /**
    * Runs the pipeline defined in the given config.
    */
  def runPipeline(conf: Config): Int = {
    implicit val state: PipelineState = createPipelineState(conf) match {
      case Success(st) => st
      case Failure(ex)  =>
        log.error(s"An error has occurred before notification configuration is available. No notifications will be sent.", ex)
        return ERROR_CODE_MAJOR_FAILURE
    }

    Try {
      // Setting the security manager that catches all System.exit() calls and records stack traces.
      // In case this fails, just ignore the feature.
      if (JvmUtils.jvmMajorVersion < 17) {
        System.setSecurityManager(new SystemExitCatcherSecurityManager(state.asInstanceOf[PipelineStateImpl]))
      } else {
        log.warn("SecurityManager is deprecated in Java 17+. Intercepting System.exit() called from libraries is disabled.")
      }
    }

    val exitCodeTry = for {
      spark      <- getSparkSession(conf, state)
      _          <- Try { state.setSparkAppId(spark.sparkContext.applicationId) }
      _          <- logBanner(spark)
      _          <- logExecutorNodes(conf, state, spark)
      appContext <- createAppContext(conf, state, spark)
      _          <- Try { state.setJournal(appContext.journal) }
      taskRunner <- createTaskRunner(conf, state, appContext, spark.sparkContext.applicationId)
      pipeline   <- getPipelineDef(conf, state, appContext)
      _          <- addSinkTables(state, pipeline, appContext)
      jobsOrig   <- splitJobs(conf, pipeline, state, appContext, spark)
      _          <- setIncrementalFlag(state, jobsOrig, appContext)
      jobs       <- filterJobs(state, jobsOrig, appContext.appConfig.runtimeConfig)
      _          <- runStartupHook(state, appContext.appConfig.hookConfig)
      _          <- validateShutdownHook(state, appContext.appConfig.hookConfig)
      _          <- initEventListeners(state)
      _          <- initPipelineNotificationTargets(state)
      _          <- validatePipeline(jobs, state, appContext, spark)
      _          <- runPipeline(conf, jobs, state, appContext, taskRunner, spark)
      _          <- shutdownTaskRunner(taskRunner, state)
    } yield {
      val exitCode = state.getExitCode
      val emoji = if (exitCode == 0) SUCCESS else FAILURE
      log.info(s"$emoji The pipeline has finished. Exit code = $exitCode")
      exitCode
    }

    resetState(state)

    exitCodeTry match {
      case Success(exitCode)      =>
        exitCode
      case Failure(ex: Throwable) =>
        log.error(s"$FAILURE The pipeline has failed with an exception.", ex)
        ERROR_CODE_FAILURE
    }
  }

  def runBulkPipelines(conf: Config): Int = {
    val runtimeConfig = RuntimeConfig.fromConfig(conf)
    if (runtimeConfig.runDateTo.isEmpty)
      throw new IllegalArgumentException("Date range is not provided when running in bulk mode.")

    val dates0 = BulkLoadDateUtils.getBulkLoadDates(runtimeConfig.runDate, runtimeConfig.runDateTo.get, runtimeConfig.bulkBatchSize)

    val dates = if (runtimeConfig.isInverseOrder)
      dates0.sortBy(d => -d.outputInfoDate.toEpochDay)
    else
      dates0.sortBy(d => d.outputInfoDate.toEpochDay)

    var overallExitCode = 0

    dates.foreach { bulkDate =>
      log.info(s"Starting the pipeline for the range: ${bulkDate.dataDateFrom}..${bulkDate.dataFateTo} outputting to ${bulkDate.outputInfoDate}")

      val currentConf = conf
        .withValue(RuntimeConfig.BULK_CURRENT_DATE_FROM, ConfigValueFactory.fromAnyRef(bulkDate.dataDateFrom.toString))
        .withValue(RuntimeConfig.BULK_CURRENT_DATE_TO, ConfigValueFactory.fromAnyRef(bulkDate.dataFateTo.toString))
        .withValue(RuntimeConfig.BULK_CURRENT_OUTPUT_INFO_DATE, ConfigValueFactory.fromAnyRef(bulkDate.outputInfoDate.toString))
        .withValue(RuntimeConfig.IS_RERUN, ConfigValueFactory.fromAnyRef(true))

      val exitCode = AppRunner.runPipeline(currentConf)
      overallExitCode |= exitCode
    }

    val emoji = if (overallExitCode == 0) SUCCESS else FAILURE

    log.info(s"$emoji The bulk history load pipeline has finished. Exit code = $overallExitCode")

    overallExitCode
  }

  private[core] def handleFailure[T](t: Try[T], state: PipelineState, stage: String): Try[T] = {
    t.recoverWith { case ex: Throwable =>
      val failEx = new RuntimeException(s"An error occurred during $stage.", ex)
      state.setFailure(stage, failEx)
      Failure(failEx)
    }
  }

  private[core] def createPipelineState(implicit conf: Config): Try[PipelineState] = {
    Try {
      val state = new PipelineStateImpl()(conf, PramenImpl.instance.notificationBuilder)
      log.info(s"Starting pipeline, batchId=${state.getBatchId}")
      state
    }
  }

  private[core] def createAppContext(implicit conf: Config,
                                     state: PipelineState,
                                     spark: SparkSession): Try[AppContext] = {
    handleFailure(Try {
      PramenImpl.instance.asInstanceOf[PramenImpl].setPipelineState(state)
      AppContextImpl(conf, state.getPipelineId, state.getBatchId)
    }, state, "initialization of the pipeline")
  }

  private[core] def createTaskRunner(implicit conf: Config,
                                     state: PipelineState,
                                     appContext: AppContext,
                                     applicationId: String): Try[TaskRunner] = {
    handleFailure(Try {
      new TaskRunnerMultithreaded(conf, appContext.bookkeeper, appContext.journal, appContext.bulkLoadStateManager, appContext.tokenLockFactory, state, appContext.appConfig.runtimeConfig, applicationId)
    }, state, "initialization of the task runner")
  }

  private[core] def initPipelineNotificationTargets(implicit state: PipelineState): Try[Unit] = {
    handleFailure(Try {
      state.asInstanceOf[PipelineStateImpl].initNotificationTargets()
    }, state, "Initialization of piepline notification targets")
  }

  private[core] def initEventListeners(implicit state: PipelineState): Try[Unit] = {
    handleFailure(Try {
      state.asInstanceOf[PipelineStateImpl].initEventListeners()
    }, state, "Initialization of event listeners")
  }

  private[core] def getSparkSession(implicit conf: Config,
                                    state: PipelineState): Try[SparkSession] = {
    handleFailure(Try {
      PipelineSparkSessionBuilder.buildSparkSession(conf)
    }, state, "Spark Session creation")
  }

  private[core] def logExecutorNodes(implicit conf: Config,
                                     state: PipelineState,
                                     spark: SparkSession): Try[Unit] = {
    handleFailure(Try {
      val logExecutorNodes = conf.getBoolean(LOG_EXECUTOR_NODES)

      if (logExecutorNodes) {
        val hosts = getExecutorNodes

        hosts.foreach(host => log.info(s"Executor node: $host"))
      }
      setExecutorNodeType(spark, state)
      setMinMaxExecutors(spark, state)
      setExecutionAdditionalProperties(spark, state)
    }, state, "Spark List of executor nodes")
  }

  private[core] def getExecutorNodes(implicit spark: SparkSession): Seq[String] = {
    val DEFAULT_DUMMY_JOB_ENTRIES = 1000000
    val sc = spark.sparkContext

    val data = sc.parallelize(1 to DEFAULT_DUMMY_JOB_ENTRIES).repartition(sc.defaultParallelism)
    data.mapPartitions { _ => Iterable(java.net.InetAddress.getLocalHost.getHostName).iterator }.collect().distinct.sorted
  }

  private[core] def setMinMaxExecutors(implicit spark: SparkSession, state: PipelineState): Unit = {
    val executors = spark.sparkContext.getExecutorMemoryStatus.keySet
        .filter(_ != "driver")

    val maxNumExecutors = spark.conf.getOption("spark.dynamicAllocation.maxExecutors").orElse(
      spark.conf.getOption("spark.executor.instances")) match {
      case Some(s) => Try(s.toInt).toOption.getOrElse(executors.size)
      case None    => executors.size
    }

    state.setNumberOfExecutorsMax(maxNumExecutors)

    val dynamicAllocEnabled = spark.conf.get("spark.dynamicAllocation.enabled", "false").toBoolean

    val minNumExecutors = if (dynamicAllocEnabled) {
      spark.conf.getOption("spark.dynamicAllocation.minExecutors") match {
        case Some(s) => Try(s.toInt).toOption.getOrElse(1)
        case None    => 1
      }
    } else {
      maxNumExecutors
    }

    state.setNumberOfExecutorsMin(minNumExecutors)
  }

  private[core] def getNumberOfExecutorCores(spark: SparkSession): Int = {
    spark.conf.getOption("spark.executor.cores") match {
      case Some(s) => Try(s.toInt).toOption.getOrElse(Runtime.getRuntime.availableProcessors())
      case None    => Runtime.getRuntime.availableProcessors()
    }
  }

  private[core] def getNumberOfExecutorMemoryMb(spark: SparkSession): Long = {
    val memAttempt1 = spark.conf.getOption("spark.executor.memory") match {
      case Some(s) => parseMemorySizeInMb(s)
      case None => None
    }

    memAttempt1.getOrElse {
      val executorMemoryStatus = spark.sparkContext.getExecutorMemoryStatus
      val executorEntries = executorMemoryStatus.filterKeys(_ != "driver")

      if (executorEntries.nonEmpty) {
        val (_, (maxMemory, _)) = executorEntries.head
        val memoryMb = Math.round(maxMemory.toDouble / (1024.0 * 1024.0))
        memoryMb
      } else {
        log.warn("No executors found to determine the amount of memory of the executor")
        0L
      }
    }
  }

  private[core] def parseMemorySizeInMb(s: String): Option[Long] = {
    val trimmed = s.trim.toLowerCase
    val memoryGb = Try {
      if (trimmed.endsWith("g")) {
        trimmed.dropRight(1).toDouble * 1024.0
      } else if (trimmed.endsWith("m")) {
        trimmed.dropRight(1).toDouble
      } else if (trimmed.endsWith("k")) {
        trimmed.dropRight(1).toDouble / 1024.0
      } else if (trimmed.endsWith("t")) {
        trimmed.dropRight(1).toDouble * 1024.0 * 1024.0
      } else {
        trimmed.toDouble / (1024.0 * 1024.0)
      }
    }
    memoryGb.map(Math.round).toOption
  }

  private[core] def setExecutionAdditionalProperties(implicit spark: SparkSession, state: PipelineState): Unit = {
    state.setExecutionAdditionalOption("jvm_vendor_version", JvmUtils.jvmVendorVersion)

    spark.conf.getOption("spark.glue.JOB_RUN_ID").foreach { glueId =>
      state.setComputeEngineId(glueId)
    }

    spark.conf.getOption("spark.glue.GLUE_VERSION").foreach { glueVersion =>
      state.setExecutionAdditionalOption("glue_version", glueVersion)
    }

    spark.conf.getOption("spark.glue.accountId").foreach { awsAccount =>
      state.setExecutionAdditionalOption("aws_account_id", awsAccount)
    }

    spark.conf.getOption("spark.glue.JOB_NAME").foreach { glueJobName =>
      state.setExecutionAdditionalOption("glue_job_name", glueJobName)
    }
  }

  private[core] def setExecutorNodeType(implicit spark: SparkSession, state: PipelineState): Unit = {
    // Get first executor and construct a string like:
    // C32M64 meaning 32 virtual CPUs and 64 GB of memory
    val cpus = getNumberOfExecutorCores(spark)
    val memoryGb = Math.round(getNumberOfExecutorMemoryMb(spark).toDouble / 1024.0)

    state.setExecutorType(s"C${cpus}M$memoryGb")    
  }

  private[core] def logBanner(implicit spark: SparkSession): Try[Unit] = {
    if (!bannerShown) {
      Try {
        val cpuArchitecture = getArchitecture.map(s => s", Driver CPU architecture: $s").getOrElse("")
        bannerShown = true
        val version = BuildPropertyUtils.instance.getFullVersion
        val banner = ResourceUtils.getResourceString("/pramen_banner.txt")
          .replace("""project_version""", version)
        log.info(s"\n$banner")
        log.info(s"Runtime Spark version: ${spark.version}$cpuArchitecture")

        spark.sparkContext.uiWebUrl.foreach(url => log.info(s"Spark URL: $url"))
      }
    } else {
      Success(()) // Short version of the Darth Vader ship? (-()-)
    }
  }
  
  private[core] def getArchitecture: Option[String] = {
    Try(System.getProperty("os.arch"))
      .toOption
      .flatMap(Option(_))
      .map(_.trim.toLowerCase)
  }
    

  private[core] def getPipelineDef(implicit conf: Config, state: PipelineState, appContext: AppContext): Try[PipelineDef] = {
    handleFailure(Try {
      PipelineDef.fromConfig(conf, appContext.appConfig.infoDateDefaults)
    }, state, "reading of the pipeline configuration")
  }

  private[core] def addSinkTables(implicit state: PipelineState, pipelineDef: PipelineDef, appContext: AppContext): Try[Unit] = {
    handleFailure(Try {
      val sinkTables = pipelineDef.operations.flatMap { op =>
        op.operationType match {
          case sink: OperationType.Sink =>
            sink.sinkTables.map { sinkTable =>
              sinkTable.outputTableName.getOrElse(s"${sinkTable.metaTableName}->${sink.sinkName}")
            }
          case transfer: OperationType.Transfer =>
            transfer.tables.map { table =>
              table.jobMetaTableName
            }
          case _ =>
            Seq.empty[String]
        }
      }
      appContext.metastore.addSinkTables(sinkTables)
    }, state, "adding sink ")
  }

  private[core] def splitJobs(implicit conf: Config,
                              pipelineDef: PipelineDef,
                              state: PipelineState,
                              appContext: AppContext,
                              spark: SparkSession): Try[Seq[Job]] = {
    handleFailure(Try {
      val isHistoricalRun = appContext.appConfig.runtimeConfig.runDateTo.nonEmpty
      val splitter = new OperationSplitter(conf, appContext.metastore, appContext.bookkeeper, appContext.appConfig.runtimeConfig.bulkLoadCurrent, state.getBatchId)

      if (isHistoricalRun)
        log.info("This is a historical run. Making all dependencies 'passive' for all jobs...")

      pipelineDef.operations.flatMap { opOrig =>
        val op = if (isHistoricalRun) {
          preProcessOperationForHistoricalRun(opOrig)
        } else {
          opOrig
        }

        splitter.createJobs(op)
      }
    }, state, "splitting of the pipeline into jobs")
  }

  private def setIncrementalFlag(state: PipelineState, jobs: Seq[Job], appContext: AppContext): Try[Unit] = {
    handleFailure(Try {
      val metastore = appContext.metastore

      val incrementalTables = jobs.flatMap { job =>
        if (job.operation.schedule == Schedule.Incremental) {
          Option(job.outputTable.name)
        } else {
          None
        }
      }.distinct

      incrementalTables.foreach(metastore.setTableIncremental)

      log.info(s"Tables identified as incremental: ${incrementalTables.mkString(", ")}")
    }, state, "setting the incremental flag for jobs")
  }

  private[core] def preProcessOperationForHistoricalRun(ops: OperationDef): OperationDef = {
    val newDep = ops.dependencies.map(dep => dep.copy(isPassive = true))
    ops.copy(dependencies = newDep)
  }

  private[core] def filterJobs(state: PipelineState,
                               jobs: Seq[Job],
                               runtimeConfig: RuntimeConfig): Try[Seq[Job]] = {
    handleFailure(Try {
      if (runtimeConfig.runTables.isEmpty) {
        jobs
      } else {
        val pipelineTables = jobs
          .map(_.outputTable.name)
          .toSet

        val selectedTablesSet = runtimeConfig
          .runTables
          .toSet

        val notFoundJobs = runtimeConfig.runTables
          .filterNot(pipelineTables.contains)
          .sortBy(identity)

        if (notFoundJobs.nonEmpty) {
          throw new IllegalArgumentException(s"Non-existent or disabled jobs selected for execution. Output tables: ${notFoundJobs.mkString(", ")}")
        }

        jobs.filter(job => selectedTablesSet.contains(job.outputTable.name) || job.outputTable.format.isLazy)
      }
    }, state, "selecting jobs for execution")
  }

  private[core] def validatePipeline(implicit jobs: Seq[Job],
                                     state: PipelineState,
                                     appContext: AppContext,
                                     spark: SparkSession): Try[Unit] = {
    handleFailure(Try {
      val orchestrator = new OrchestratorImpl()

      orchestrator.validateJobs(jobs)

      if (jobs.isEmpty && !appContext.appConfig.runtimeConfig.allowEmptyPipeline) {
        throw new ValidationException(s"No jobs defined in the pipeline. Please, define one or more operations.")
      }

      val runDate = appContext.appConfig.runtimeConfig.runDate

      if (runDate.isBefore(appContext.appConfig.infoDateDefaults.startDate)) {
        throw new ValidationException(s"The requested run date '$runDate' is older than the information start date '${appContext.appConfig.infoDateDefaults.startDate}'.")
      }
    }, state, "validating the pipeline")
  }

  private[core] def runPipeline(implicit conf: Config,
                                jobs: Seq[Job],
                                state: PipelineState,
                                appContext: AppContext,
                                taskRunner: TaskRunner,
                                spark: SparkSession): Try[Unit] = {
    handleFailure(Try {
      implicit val jobRunner: ConcurrentJobRunner = new ConcurrentJobRunnerImpl(
        appContext.appConfig.runtimeConfig,
        appContext.bookkeeper,
        appContext.bulkLoadStateManager,
        taskRunner,
        spark.sparkContext.applicationId)

      implicit val repartitioner: JobRepartitioner = appContext.appConfig.runtimeConfig.bulkLoadCurrent match {
        case Some(bulkConfig) => new JobRepartitionerImpl(bulkConfig, appContext.bulkLoadStateManager, appContext.metastore, conf, spark.sparkContext.applicationId, state.getBatchId)(spark)
        case None => new JobRepartitionerNull
      }

      TransientJobManager.setTaskRunner(taskRunner)

      val orchestrator = new OrchestratorImpl()

      orchestrator.runJobs(jobs)

      state.setSuccess()
    }, state, "running the pipeline")
  }

  private[core] def runStartupHook(state: PipelineState,
                                   hookConfig: HookConfig): Try[Unit] = {

    val tryHandler: Try[Unit] =
      hookConfig.startupHook match {
        case Some(hookTry) => hookTry match {
          case Success(runnable) => Try {
            log.info(s"Running the startup hook...")
            runnable.run()
          }
          case Failure(ex) =>
            log.warn(s"An error has occurred while instantiating the startup hook. The exception will be re-thrown.")
            Failure(ex)
        }
        case None =>
          Success[Unit](())
      }

    handleFailure(tryHandler, state, "running the startup hook")
  }

  private[core] def validateShutdownHook(state: PipelineState,
                                         hookConfig: HookConfig): Try[Unit] = {
    val tryHandler: Try[Unit] =
      hookConfig.shutdownHook match {
        case Some(hookTry) =>
          log.info(s"Validating the shutdown hook...")
          hookTry match {
            case Success(_)  =>
              state.setShutdownHookCanRun()
              Success[Unit](())
            case Failure(ex) =>
              log.warn(s"An error has occurred while instantiating the shutdown hook. The exception will be re-thrown.")
              Failure(ex)
          }
        case None => Success[Unit](())
      }

    handleFailure(tryHandler, state, "validating the shutdown hook")
  }

  private[core] def shutdownTaskRunner(taskRunner: TaskRunner, state: PipelineState): Try[Unit] = {
    handleFailure(Try {
      taskRunner.close()
    }, state, "shutting down task runner execution context")
  }

  private[core] def resetState(state: PipelineState): Unit = {
    Try {
      if (JvmUtils.jvmMajorVersion < 17) {
        System.setSecurityManager(null)
      }
    }

    // Neither of these should throw any exceptions.
    // The handling of exceptions is added as a precaution.
    runIgnoringExceptions {
      log.info("Cleaning metastore transient table state...")
      TransientTableManager.reset()
    }
    runIgnoringExceptions {
      log.info("Cleaning metastore transient job state...")
      TransientJobManager.reset()
    }
    runIgnoringExceptions {
      log.info("Cleaning pramen impl...")
      PramenImpl.reset()
    }
    runIgnoringExceptions {
      log.info("Cleaning pramen state...")
      state.close()
    }
  }

  private [core] def runIgnoringExceptions(action: => Unit): Unit = {
    Try {
      action
    }.recover({
      case ex: Throwable => log.error("Error cleaning up the app state.", ex)
    })
  }
}
