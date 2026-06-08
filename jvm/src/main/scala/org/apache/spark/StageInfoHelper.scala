package org.apache.spark

import org.apache.spark.rdd.RDDOperationScope
import org.apache.spark.scheduler.StageInfo

/**
 * Extracts operator names from StageInfo.rddInfos scopes.
 *
 * Must live in `org.apache.spark` because `RDDOperationScope` is `private[spark]`.
 * This is the same information the Spark UI shows in the stage DAG visualization.
 */
object StageInfoHelper {

  /**
   * Extract unique operator names from the RDD scope chain.
   *
   * Returns names like: Seq("WholeStageCodegen (1)", "Sort", "Exchange", "Scan parquet")
   * preserving the order they appear in the RDD lineage.
   */
  def extractOperators(stageInfo: StageInfo): Seq[String] = {
    val seen = scala.collection.mutable.LinkedHashSet.empty[String]
    stageInfo.rddInfos.foreach { rddInfo =>
      rddInfo.scope.foreach(collectScopeNames(_, seen))
    }
    seen.toSeq
  }

  private def collectScopeNames(
      scope: RDDOperationScope,
      seen: scala.collection.mutable.LinkedHashSet[String]
  ): Unit = {
    seen += scope.name
    scope.parent.foreach(collectScopeNames(_, seen))
  }
}
