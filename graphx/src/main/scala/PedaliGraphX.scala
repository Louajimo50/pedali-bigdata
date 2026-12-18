// Partie 6 - Analyse du graphe stations -> trajets avec GraphX (API Scala / RDD)
//
// Entrees (produites par jobs/part6_graphframes.py) :
//   s3a://lake/gold/graph_input/vertices   id, name, city, district, zone_type, capacity, lat, lon
//   s3a://lake/gold/graph_input/edges      src, dst, trips, avg_duration_s, avg_distance_km, trips_<periode>, city
// Sorties : s3a://lake/gold/graph_analysis/result_type=gx_*/city=<ville>/
//
// Lancement (spark-shell, sans compilation) :  ./graphx/run_graphx.sh
// ou compile avec sbt :  sbt package && spark-submit --class PedaliGraphX target/scala-2.12/pedali-graphx_2.12-1.0.jar
//
// Pas de package ni de case class : le meme fichier est charge tel quel dans spark-shell (-i).

import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object PedaliGraphX {

  val Gold = "s3a://lake/gold"
  val Out = s"$Gold/graph_analysis"
  val Root = sys.env.getOrElse("PEDALI_HOME", "/opt/pedali")

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("pedali-part6-graphx").getOrCreate()
    run(spark)
    spark.stop()
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir("/tmp/pedali-graphx-checkpoints")
    val report = new StringBuilder
    val timings = scala.collection.mutable.LinkedHashMap[String, Double]()

    def say(s: String): Unit = { println(s); report.append(s).append("\n") }
    def banner(s: String): Unit = say("\n" + "=" * 90 + "\n  " + s + "\n" + "=" * 90)
    def timed[T](key: String)(f: => T): T = {
      val t0 = System.nanoTime()
      val r = f
      val dt = (System.nanoTime() - t0) / 1e9
      timings(key) = dt
      say(f"  [temps] $key%-30s $dt%.2f s")
      r
    }
    def export(df: DataFrame, resultType: String): Unit =
      df.write.mode("overwrite").partitionBy("city").parquet(s"$Out/result_type=$resultType")

    // ------------------------------------------------------------------ 1. lecture + VertexId
    banner("GraphX - construction du graphe")
    val vdf = spark.read.parquet(s"$Gold/graph_input/vertices")
    val edf = spark.read.parquet(s"$Gold/graph_input/edges")

    // VertexId numerique unique (Long) : index des identifiants de station tries
    val idMap: DataFrame = vdf.select("id").as[String].rdd.sortBy(identity, ascending = true, numPartitions = 1)
      .zipWithIndex().toDF("id", "vid").cache()

    // attribut de sommet : (station_id, city, zone_type, capacity)
    val verticesRDD: RDD[(VertexId, (String, String, String, Int))] = vdf.join(idMap, "id")
      .select("vid", "id", "city", "zone_type", "capacity").rdd
      .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3), r.getInt(4))))

    // attribut d'arete : (trips, avg_duration_s, avg_distance_km)
    val edgesRDD: RDD[Edge[(Long, Double, Double)]] = edf
      .join(idMap.toDF("src", "src_vid"), "src")
      .join(idMap.toDF("dst", "dst_vid"), "dst")
      .select("src_vid", "dst_vid", "trips", "avg_duration_s", "avg_distance_km").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), (r.getLong(2), r.getDouble(3), r.getDouble(4))))

    val graph: Graph[(String, String, String, Int), (Long, Double, Double)] =
      timed("gx_build_graph") {
        val g = Graph(verticesRDD, edgesRDD).cache()
        g.vertices.count(); g.edges.count()
        g
      }
    say(s"sommets = ${graph.numVertices} | aretes = ${graph.numEdges} | trajets = ${graph.edges.map(_.attr._1).sum().toLong}")

    // ------------------------------------------------------------------ 2. degres (bruts et ponderes)
    banner("Degres (inDegrees / outDegrees / degrees) et degres ponderes par le nombre de trajets")
    val degrees: DataFrame = timed("gx_degrees") {
      val inW = graph.aggregateMessages[Long](ctx => ctx.sendToDst(ctx.attr._1), _ + _)
      val outW = graph.aggregateMessages[Long](ctx => ctx.sendToSrc(ctx.attr._1), _ + _)
      val df = graph.vertices
        .leftJoin(graph.inDegrees) { (_, v, d) => (v, d.getOrElse(0)) }
        .leftJoin(graph.outDegrees) { (_, a, d) => (a._1, a._2, d.getOrElse(0)) }
        .leftJoin(inW) { (_, a, w) => (a._1, a._2, a._3, w.getOrElse(0L)) }
        .leftJoin(outW) { (_, a, w) => (a._1, a._2, a._3, a._4, w.getOrElse(0L)) }
        .map { case (vid, (v, in, out, wIn, wOut)) => (v._1, v._2, v._3, vid, in, out, in + out, wIn, wOut, wIn - wOut) }
        .toDF("id", "city", "zone_type", "vid", "inDegree", "outDegree", "degree", "in_trips", "out_trips", "net_trips")
        .cache()
      df.count()
      df
    }
    degrees.orderBy(desc("degree")).show(8, truncate = false)
    export(degrees, "gx_degrees")

    // ------------------------------------------------------------------ 3. PageRank
    banner("PageRank statique (20 iterations, resetProbability = 0.15)")
    val pr = timed("gx_pagerank") {
      val p = graph.staticPageRank(20, 0.15).vertices.cache()
      p.count()
      p
    }
    // variante ponderee : multigraphe avec une arete par trajet (le poids = nombre de trajets)
    val prWeighted = timed("gx_pagerank_weighted") {
      val multi = Graph(verticesRDD, edgesRDD.flatMap(e => Iterator.fill(e.attr._1.toInt)(Edge(e.srcId, e.dstId, 1))))
      val p = multi.staticPageRank(20, 0.15).vertices.cache()
      p.count()
      p
    }
    val pagerank = graph.vertices.join(pr).join(prWeighted)
      .map { case (vid, ((v, p), pw)) => (v._1, v._2, v._3, vid, p, pw) }
      .toDF("id", "city", "zone_type", "vid", "pagerank", "pagerank_weighted")
      .join(vdf.select("id", "name"), "id")
      .cache()
    say("Top 10 des stations les plus centrales (PageRank) :")
    pagerank.orderBy(desc("pagerank")).limit(10).collect().foreach { r =>
      say(f"  ${r.getAs[String]("id")}%-10s ${r.getAs[String]("name")}%-30s ${r.getAs[String]("city")}%-10s " +
        f"${r.getAs[String]("zone_type")}%-16s PR=${r.getAs[Double]("pagerank")}%.4f  PR pondere=${r.getAs[Double]("pagerank_weighted")}%.4f")
    }
    export(pagerank, "gx_pagerank")

    // ------------------------------------------------------------------ 4. composantes connexes
    banner("Composantes connexes (faibles) et fortement connexes")
    val cc = timed("gx_connected_components") {
      val c = graph.connectedComponents().vertices.cache(); c.count(); c
    }
    val scc = timed("gx_strongly_connected") {
      val c = graph.stronglyConnectedComponents(10).vertices.cache(); c.count(); c
    }
    val components = graph.vertices.join(cc).join(scc)
      .map { case (vid, ((v, c), s)) => (v._1, v._2, vid, c, s) }
      .toDF("id", "city", "vid", "component", "scc")
      .cache()
    val ccSummary = components.groupBy("component")
      .agg(count("*").as("stations"), concat_ws(",", collect_set("city")).as("cities"))
      .orderBy(desc("stations"))
    ccSummary.show(truncate = false)
    ccSummary.collect().foreach(r => say(s"  composante ${r.getLong(0)} : ${r.getLong(1)} stations (${r.getString(2)})"))
    val sccSummary = components.groupBy("city", "scc").count()
      .groupBy("city").agg(count("*").as("nb_scc"), max("count").as("plus_grande_scc"))
      .orderBy("city")
    sccSummary.collect().foreach(r =>
      say(s"  ${r.getString(0)} : ${r.getLong(1)} composantes fortement connexes, la plus grande = ${r.getLong(2)} stations"))
    export(components, "gx_components")

    // ------------------------------------------------------------------ 5. plus courts chemins
    banner("ShortestPaths vers la gare principale de chaque ville (nombre de sauts)")
    val mains = spark.read.option("multiLine", "true").json(s"file://$Root/data/scenarios.json")
      .select("main_stations.*").first()
    val mainIds: Map[String, String] = mains.schema.fieldNames.map(c => c -> mains.getAs[String](c)).toMap
    val landmarks: Map[VertexId, String] = idMap.filter($"id".isin(mainIds.values.toSeq: _*))
      .as[(String, Long)].collect().map { case (s, v) => v -> s }.toMap
    say("stations de reference : " + mainIds.map { case (c, s) => s"$c=$s" }.mkString(", "))
    val sp = timed("gx_shortest_paths") {
      val s = ShortestPaths.run(graph, landmarks.keys.toSeq).vertices.cache(); s.count(); s
    }
    val lmBc = spark.sparkContext.broadcast(landmarks)
    val shortest = graph.vertices.join(sp)
      .flatMap { case (vid, (v, dist)) =>
        dist.toSeq.map { case (lm, hops) => (v._1, v._2, vid, lmBc.value(lm), hops) }
      }
      .toDF("id", "city", "vid", "landmark", "hops")
      .join(vdf.select($"id".as("landmark"), $"city".as("landmark_city")), "landmark")
      .filter($"city" === $"landmark_city")
      .cache()
    val spSummary = shortest.groupBy("city", "landmark")
      .agg(count("*").as("stations_atteignant_la_gare"), round(avg("hops"), 2).as("sauts_moyens"), max("hops").as("sauts_max"))
      .orderBy("city")
    spSummary.show(truncate = false)
    spSummary.collect().foreach(r =>
      say(s"  ${r.getString(0)} -> ${r.getString(1)} : ${r.getLong(2)} stations, ${r.getDouble(3)} sauts en moyenne, max ${r.getInt(4)}"))
    export(shortest, "gx_shortest_paths")

    // ------------------------------------------------------------------ 6. temps d'execution
    banner("Temps d'execution GraphX")
    val t = timings.toSeq.toDF("step", "seconds")
    t.write.mode("overwrite").parquet(s"$Out/result_type=gx_timings")
    timings.foreach { case (k, v) => say(f"  $k%-30s $v%.2f s") }

    val path = java.nio.file.Paths.get(s"$Root/results/part6_graphx_report.txt")
    java.nio.file.Files.write(path, report.toString.getBytes("UTF-8"))
    println(s"-> $path")
  }
}
