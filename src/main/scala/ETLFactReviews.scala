import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.jdbc.JdbcDialects
import org.apache.spark.sql.types._
import java.util.Properties

object ETLFactReviews {
  def main(args: Array[String]): Unit = {
   
    val spark = SparkSession.builder()
      .appName("Projet Yelp ETL - Fact Reviews Final")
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
      println("\n=== DÉBUT DU TRAITEMENT : FACT_REVIEWS ===")
     
      println("1. Lecture de la table yelp.review (PostgreSQL)...")
      val dfReviewRaw = spark.read.jdbc(urlPG, "yelp.review", "spark_partition", 0, 99, 10, propsPG)

      println("2. Lecture de la table yelp.elite (PostgreSQL)...")
      val dfEliteRaw = spark.read.jdbc(urlPG, "yelp.elite", propsPG)

      println("3. Préparation de la jointure Elite...")
      val dfReviewWithYear = dfReviewRaw.withColumn("review_year", year(col("date")))

      val dfJoined = dfReviewWithYear.join(dfEliteRaw,
        dfReviewWithYear("user_id") === dfEliteRaw("user_id") &&
        dfReviewWithYear("review_year") === dfEliteRaw("year"),
        "left_outer"
      )

      println("4. Application du schéma cible...")
      val factReviews = dfJoined.select(
        dfReviewWithYear("review_id").as("ID_REVIEW"),
        dfReviewWithYear("business_id").as("FK_BUSINESS"),
        dfReviewWithYear("user_id").as("FK_USER"),        
        date_format(dfReviewWithYear("date"), "yyyyMMdd").cast(IntegerType).as("FK_TEMPS"),
        col("stars").as("NOTE_ETOILE"),      
        col("useful").as("VOTES_UTILES"),    
        when(dfEliteRaw("year").isNotNull, 1).otherwise(0).as("EST_AVIS_ELITE"),
        dfReviewWithYear("date").as("DATE_AVIS"),
        col("funny").as("VOTE_DROLE"),            
        col("cool").as("VOTE_COOL")             
      )

      println("Aperçu des données prêtes à charger :")
      factReviews.show(5)
     
      println(s"5. Écriture dans Oracle table FACT_REVIEWS (User: $monLogin)...")
      factReviews.write.mode("overwrite").option("batchsize", 5000).jdbc(urlOracle, "FACT_REVIEWS", propsOracle)
      println("\n=== SUCCÈS : Table FACT_REVIEWS chargée ! ===")

    } catch {
      case e: Exception =>
        println("\n!!! ERREUR CRITIQUE DURANT L'ETL !!!")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
