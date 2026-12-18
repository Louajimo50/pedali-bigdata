// Alternative a run_graphx.sh : compiler un jar et le soumettre avec spark-submit
//   sbt package
//   spark-submit --class PedaliGraphX target/scala-2.12/pedali-graphx_2.12-1.0.jar
name := "pedali-graphx"
version := "1.0"
scalaVersion := "2.12.18"          // Spark 3.5.3 est compile pour Scala 2.12

val sparkVersion = "3.5.3"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided"
)
