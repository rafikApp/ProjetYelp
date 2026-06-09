name := "ProjetYelp"

version := "1.0"

scalaVersion := "2.12.15"

// Dépendances nécessaires pour le TP
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.3.0",
  "org.apache.spark" %% "spark-sql" % "3.3.0",
  "org.postgresql" % "postgresql" % "42.5.0",       // Pour lire yelp.user/review
  "com.oracle.database.jdbc" % "ojdbc8" % "21.9.0.0" // Pour écrire dans le Data Warehouse
)
