import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.jdbc.JdbcDialects
import org.apache.spark.sql.types._
import java.util.Properties

object ETLBusiness {
  def main(args: Array[String]): Unit = {
    
    val spark = SparkSession.builder()
      .appName("Projet Yelp ETL - Business")
      .master("local[*]") 
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // On instancie le dialecte défini dans ETLUsers.scala
    val dialect = new OracleDialect
    JdbcDialects.registerDialect(dialect)

    val monLogin = "rr314702" 
    val urlOracle = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val propsOracle = new Properties()
    propsOracle.put("user", monLogin)
    propsOracle.put("password", monLogin)

    // --- CHEMIN LOCAL ---
    // Assure-toi que le fichier s'appelle bien "business.json" et qu'il est 
    // placé à la racine de ton dossier ProjetYelp.
    // S'il a gardé son nom d'origine, remplace par "yelp_academic_dataset_business.json"
    val pathBusiness = "business.json" 

    try {
      println("\n=== 1. Traitement de DIM_BUSINESS ===")
      val dfBusinessRaw = spark.read.json(pathBusiness)

      val dimBusiness = dfBusinessRaw.select(
        col("business_id").as("ID_BUSINESS"),
        col("name").as("NOM_COMMERCE"),
        col("city").as("VILLE"),
        col("state").as("ETAT"),
        split(col("categories"), ", ").getItem(0).as("CATEGORIE_PRIN"),
        col("stars").as("NOTE_MOY_ACTUELLE"),
        col("review_count").as("NB_AVIS_TOTAL"),
        when(col("attributes.BusinessParking").isNotNull && col("attributes.BusinessParking").contains("True"), 1).otherwise(0).as("A_PARKING"),
        when(col("attributes.WiFi").isNull, 0).when(col("attributes.WiFi").contains("no"), 0).otherwise(1).as("A_WIFI"),
        col("attributes.RestaurantsPriceRange2").cast(IntegerType).as("NIVEAU_PRIX"),
        when(col("is_open") === 1, 1).otherwise(0).as("EST_OUVERT")
      )

      println("Aperçu des données :")
      dimBusiness.show(5)

      println(s"Écriture dans Oracle (User: $monLogin)...")
      dimBusiness.write.mode("overwrite").jdbc(urlOracle, "DIM_BUSINESS", propsOracle)
      println("Succès ! Table DIM_BUSINESS créée.")

    } catch {
      case e: Exception => 
        println("ERREUR DURANT L'ETL :")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
