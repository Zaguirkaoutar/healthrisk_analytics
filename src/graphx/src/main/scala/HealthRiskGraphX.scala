import java.io.{File, PrintWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.Instant

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.graphx.lib.LabelPropagation
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}

import scala.io.Source

/**
 * Module C (Hajar) — Analyse de graphe des relations statistiques avec Apache Spark GraphX.
 *
 * Construit un graphe non orienté (arêtes canoniques srcId < dstId) reliant les facteurs
 * de risque et maladies chroniques déclarées (préparés depuis BRFSS 2023 ou depuis un jeu
 * synthétique de test clairement identifié).
 *
 * Indicateurs calculés via GraphX :
 *   - Degré de chaque sommet (`degrees`)
 *   - Degré pondéré (somme des poids statistiques via `aggregateMessages`)
 *   - Composantes connexes (`connectedComponents`)
 *   - Communautés détectées via Label Propagation (`LabelPropagation.run`)
 *   - Centralité PageRank (`pageRank`)
 *   - Nombre de triangles (`triangleCount`)
 *   - Densité globale du graphe
 *
 * Usage :
 *   spark-submit --class HealthRiskGraphX --master "local[*]" target/healthrisk-graphx-1.0.0.jar \
 *     --vertices ../../reports/advanced/graphx_input/synthetic/vertices.csv \
 *     --edges    ../../reports/advanced/graphx_input/synthetic/edges.csv \
 *     --output   ../../reports/advanced/graphx_output/synthetic \
 *     --min-weight 1.0 \
 *     --source-label "Jeu synthétique provisoire" \
 *     --is-synthetic true
 *
 * NOTE : Ce graphe représente uniquement des ASSOCIATIONS STATISTIQUES (co-occurrences / lift),
 * jamais des liens de causalité ni des diagnostics médicaux.
 */
object HealthRiskGraphX {

  case class NodeAttr(
      code: String,
      label: String,
      nodeType: String,
      prevalencePct: Double,
      count: Long
  )

  case class EdgeAttr(
      weight: Double,
      cooccurrenceCount: Long,
      lift: Double,
      jaccard: Double
  )

  private def parseArgs(args: Array[String]): Map[String, String] = {
    val parsed = scala.collection.mutable.Map[String, String]()
    var i = 0
    while (i < args.length) {
      if (args(i).startsWith("--") && i + 1 < args.length) {
        parsed(args(i).stripPrefix("--")) = args(i + 1)
        i += 2
      } else {
        i += 1
      }
    }
    parsed.toMap
  }

  private def splitCsvLine(line: String): Array[String] = {
    // Parseur CSV simple supportant les champs entre guillemets
    val result = scala.collection.mutable.ArrayBuffer[String]()
    val current = new StringBuilder
    var inQuotes = false
    for (ch <- line) {
      if (ch == '"') {
        inQuotes = !inQuotes
      } else if (ch == ',' && !inQuotes) {
        result += current.toString().trim
        current.clear()
      } else {
        current.append(ch)
      }
    }
    result += current.toString().trim
    result.toArray
  }

  private def escapeJson(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")

  private def fmt(value: Double, decimals: Int): String =
    String.format(java.util.Locale.US, s"%.${decimals}f", Double.box(value))

  private def writeTextFile(path: String, content: String): Unit = {
    val pw = new PrintWriter(new File(path), StandardCharsets.UTF_8.name())
    try {
      pw.write(content)
    } finally {
      pw.close()
    }
  }

  def main(args: Array[String]): Unit = {
    val t0 = System.nanoTime()
    val params = parseArgs(args)

    val verticesPath = params.getOrElse("vertices", "reports/advanced/graphx_input/synthetic/vertices.csv")
    val edgesPath = params.getOrElse("edges", "reports/advanced/graphx_input/synthetic/edges.csv")
    val outputDir = params.getOrElse("output", "reports/advanced/graphx_output/synthetic")
    val minWeight = params.getOrElse("min-weight", "1.0").toDouble
    val maxLpaSteps = params.getOrElse("lpa-steps", "10").toInt
    val sourceLabel = params.getOrElse("source-label", "Source non spécifiée")
    val isSynthetic = params.getOrElse("is-synthetic", "true").toBoolean

    Files.createDirectories(Paths.get(outputDir))

    val conf = new SparkConf()
      .setAppName("HealthRiskAnalytics_GraphX")
      .setIfMissing("spark.master", "local[*]")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
      .set("spark.ui.enabled", "false")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      // Lecture locale des CSV (évite les problèmes de glob Hadoop sur Windows)
      val vertexLines = {
        val src = Source.fromFile(verticesPath, "UTF-8")
        try src.getLines().drop(1).filter(_.trim.nonEmpty).toList
        finally src.close()
      }
      val edgeLines = {
        val src = Source.fromFile(edgesPath, "UTF-8")
        try src.getLines().drop(1).filter(_.trim.nonEmpty).toList
        finally src.close()
      }

      val parsedVertices: Seq[(VertexId, NodeAttr)] = vertexLines.map { line =>
        val cols = splitCsvLine(line)
        val vid = cols(0).toLong
        (vid, NodeAttr(cols(1), cols(2), cols(3), cols(4).toDouble, cols(5).toLong))
      }

      // Arêtes canoniques (srcId < dstId) requises pour triangleCount dans GraphX
      val parsedEdges: Seq[Edge[EdgeAttr]] = edgeLines.flatMap { line =>
        val cols = splitCsvLine(line)
        val a = cols(0).toLong
        val b = cols(1).toLong
        val w = cols(2).toDouble
        val coocc = cols(3).toLong
        val lift = cols(4).toDouble
        val jaccard = cols(5).toDouble
        if (a != b && w >= minWeight) {
          val (s, d) = if (a < b) (a, b) else (b, a)
          Some(Edge(s, d, EdgeAttr(w, coocc, lift, jaccard)))
        } else None
      }

      val verticesRdd: RDD[(VertexId, NodeAttr)] = sc.parallelize(parsedVertices)
      val edgesRdd: RDD[Edge[EdgeAttr]] = sc.parallelize(parsedEdges)

      val defaultAttr = NodeAttr("UNKNOWN", "Inconnu", "unknown", 0.0, 0L)
      val graph: Graph[NodeAttr, EdgeAttr] = Graph(verticesRdd, edgesRdd, defaultAttr).partitionBy(
        org.apache.spark.graphx.PartitionStrategy.RandomVertexCut
      ).cache()

      val numVertices = graph.numVertices
      val numEdges = graph.numEdges
      val density = if (numVertices > 1) {
        (2.0 * numEdges.toDouble) / (numVertices.toDouble * (numVertices.toDouble - 1.0))
      } else 0.0

      // 1. Degrés simples et pondérés
      val degreeMap = graph.degrees.collectAsMap().toMap
      val weightedDegreeRdd = graph.aggregateMessages[Double](
        ctx => {
          ctx.sendToSrc(ctx.attr.weight)
          ctx.sendToDst(ctx.attr.weight)
        },
        _ + _
      )
      val weightedDegreeMap = weightedDegreeRdd.collectAsMap().toMap

      // 2. Composantes connexes
      val ccMap = graph.connectedComponents().vertices.collectAsMap().toMap
      val numConnectedComponents = ccMap.values.toSet.size

      // 3. Détection de communautés (Label Propagation)
      val lpaGraph = LabelPropagation.run(graph, maxLpaSteps)
      val communityMap = lpaGraph.vertices.collectAsMap().toMap
      val numCommunities = communityMap.values.toSet.size

      // 4. PageRank (centralité)
      val prMap = graph.pageRank(0.001).vertices.collectAsMap().toMap

      // 5. Nombre de triangles par sommet
      val triMap = graph.triangleCount().vertices.collectAsMap().toMap

      // Construction des résultats sommets triés par degré pondéré décroissant
      val nodesRows = parsedVertices.map { case (vid, attr) =>
        val deg = degreeMap.getOrElse(vid, 0)
        val wDeg = weightedDegreeMap.getOrElse(vid, 0.0)
        val cc = ccMap.getOrElse(vid, vid)
        val comm = communityMap.getOrElse(vid, vid)
        val pr = prMap.getOrElse(vid, 0.0)
        val tri = triMap.getOrElse(vid, 0)
        (vid, attr, deg, wDeg, cc, comm, pr, tri)
      }.sortBy(x => (-x._4, -x._3))

      // Export CSV : graphx_nodes.csv
      val nodesCsvHeader = "vertex_id,code,label,node_type,prevalence_pct,count,degree,weighted_degree,connected_component,community,pagerank,triangles"
      val nodesCsvBody = nodesRows.map { case (vid, attr, deg, wDeg, cc, comm, pr, tri) =>
        val safeLbl = "\"" + attr.label.replace("\"", "'") + "\""
        s"$vid,${attr.code},$safeLbl,${attr.nodeType},${fmt(attr.prevalencePct, 2)},${attr.count},$deg,${fmt(wDeg, 4)},$cc,$comm,${fmt(pr, 4)},$tri"
      }
      writeTextFile(s"$outputDir/graphx_nodes.csv", (nodesCsvHeader +: nodesCsvBody).mkString("\n"))

      // Export CSV : graphx_edges.csv
      val attrById = parsedVertices.toMap
      val edgesCsvHeader = "src_id,dst_id,src_label,dst_label,weight,cooccurrence_count,lift,jaccard"
      val edgesCsvBody = parsedEdges.sortBy(-_.attr.weight).map { e =>
        val sLbl = "\"" + attrById.get(e.srcId).map(_.label).getOrElse(e.srcId.toString).replace("\"", "'") + "\""
        val dLbl = "\"" + attrById.get(e.dstId).map(_.label).getOrElse(e.dstId.toString).replace("\"", "'") + "\""
        s"${e.srcId},${e.dstId},$sLbl,$dLbl,${fmt(e.attr.weight, 4)},${e.attr.cooccurrenceCount},${fmt(e.attr.lift, 4)},${fmt(e.attr.jaccard, 4)}"
      }
      writeTextFile(s"$outputDir/graphx_edges.csv", (edgesCsvHeader +: edgesCsvBody).mkString("\n"))

      val elapsedSec = (System.nanoTime() - t0) / 1e9
      val avgDegree = if (numVertices > 0) (2.0 * numEdges.toDouble) / numVertices.toDouble else 0.0
      val isolatedCount = nodesRows.count(_._3 == 0)

      val ccSizesJson = ccMap.values.groupBy(identity).mapValues(_.size).toSeq.sortBy(-_._2).map {
        case (id, sz) => s"""{"component_id": $id, "size": $sz}"""
      }.mkString(", ")

      val commSizesJson = communityMap.values.groupBy(identity).mapValues(_.size).toSeq.sortBy(-_._2).map {
        case (id, sz) => s"""{"community_id": $id, "size": $sz}"""
      }.mkString(", ")

      val topNodesJson = nodesRows.take(5).map { case (vid, attr, deg, wDeg, cc, comm, pr, tri) =>
        s"""{"vertex_id": $vid, "label": "${escapeJson(attr.label)}", "degree": $deg, "weighted_degree": ${fmt(wDeg, 4)}, "pagerank": ${fmt(pr, 4)}, "community": $comm, "triangles": $tri}"""
      }.mkString(", ")

      val summaryJson =
        s"""{
           |  "generated_at_utc": "${Instant.now().toString}",
           |  "duration_seconds": ${"%.3f".formatLocal(java.util.Locale.US, elapsedSec)},
           |  "engine": "Apache Spark GraphX (Scala 2.12 / Spark 3.5)",
           |  "is_synthetic": $isSynthetic,
           |  "data_source_label": "${escapeJson(sourceLabel)}",
           |  "min_weight_threshold": ${"%.3f".formatLocal(java.util.Locale.US, minWeight)},
           |  "metrics": {
           |    "num_vertices": $numVertices,
           |    "num_edges": $numEdges,
           |    "density": ${"%.4f".formatLocal(java.util.Locale.US, density)},
           |    "avg_degree": ${"%.3f".formatLocal(java.util.Locale.US, avgDegree)},
           |    "isolated_vertices": $isolatedCount,
           |    "num_connected_components": $numConnectedComponents,
           |    "num_communities_lpa": $numCommunities
           |  },
           |  "connected_components": [$ccSizesJson],
           |  "communities_lpa": [$commSizesJson],
           |  "top_nodes": [$topNodesJson],
           |  "limits": "Le graphe décrit des co-occurrences statistiques (Lift / Jaccard) et non une causalité médicale. Label Propagation peut varier selon la densité du graphe."
           |}""".stripMargin

      writeTextFile(s"$outputDir/graphx_summary.json", summaryJson)
      graph.unpersist()

      println(f"[OK] GraphX terminé en $elapsedSec%.2f s | Sommets=$numVertices | Arêtes=$numEdges | Composantes=$numConnectedComponents | Communautés=$numCommunities")
      println(s"     Sortie : $outputDir")
    } finally {
      sc.stop()
    }
  }
}
