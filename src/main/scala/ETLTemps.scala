import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.jdbc.JdbcDialects
import org.apache.spark.sql.types._
import java.util.Properties

object ETLTemps {
  def main(args: Array[String]): Unit = {
   
    val spark = SparkSession.builder()
      .appName("Projet Yelp ETL - Dim Temps")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val dialect = new OracleDialect
    JdbcDialects.registerDialect(dialect)

    val monLogin = "rr314702"
    val urlOracle = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val propsOracle = new Properties()
    propsOracle.put("user", monLogin)
    propsOracle.put("password", monLogin)

    val urlPG = "jdbc:postgresql://stendhal.iem:5432/tpid2020"
    val propsPG = new Properties()
    propsPG.put("user", "tpid")
    propsPG.put("password", "tpid")
    propsPG.put("driver", "org.postgresql.Driver")

    try {
      println("\n=== Création de DIM_TEMPS ===")
      println("Lecture des dates dans PostgreSQL...")
      val dfDates = spark.read.jdbc(urlPG, "yelp.review", propsPG).select(col("date")).distinct()

      val dimTemps = dfDates.select(
        date_format(col("date"), "yyyyMMdd").cast(IntegerType).as("ID_TEMPS"),
        col("date").as("DATE_JOUR"),
        year(col("date")).as("ANNEE"),
        month(col("date")).as("MOIS"),
        quarter(col("date")).as("TRIMESTRE"),
        date_format(col("date"), "EEEE").as("JOUR_SEMAINE"),
        when(dayofweek(col("date")).isin(1, 7), 1).otherwise(0).as("EST_WEEKEND")
      )

      println("Aperçu de DIM_TEMPS :")
      dimTemps.show(5)

      println(s"Écriture de DIM_TEMPS dans Oracle (User: $monLogin)...")
      dimTemps.write.mode("overwrite").jdbc(urlOracle, "DIM_TEMPS", propsOracle)
      println("Succès ! Dimension Temps créée.")

    } catch {
      case e: Exception =>
        println("ERREUR DURANT L'ETL :")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
