import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.jdbc.{JdbcDialect, JdbcDialects, JdbcType}
import org.apache.spark.sql.types._
import java.util.Properties

// --- DÉFINITION UNIQUE DU DIALECTE ORACLE POUR TOUT LE PROJET ---
class OracleDialect extends JdbcDialect {
  override def getJDBCType(dt: DataType): Option[JdbcType] = dt match {
    case BooleanType => Some(JdbcType("NUMBER(1)", java.sql.Types.INTEGER))
    case StringType => Some(JdbcType("VARCHAR2(4000)", java.sql.Types.VARCHAR))
    case IntegerType => Some(JdbcType("NUMBER(10)", java.sql.Types.INTEGER))
    case LongType => Some(JdbcType("NUMBER(19)", java.sql.Types.BIGINT))
    case FloatType => Some(JdbcType("NUMBER(19, 4)", java.sql.Types.FLOAT))
    case DoubleType => Some(JdbcType("NUMBER(19, 4)", java.sql.Types.DOUBLE))
    case DateType => Some(JdbcType("DATE", java.sql.Types.DATE))
    case TimestampType => Some(JdbcType("TIMESTAMP", java.sql.Types.TIMESTAMP))
    case _ => None
  }
  override def canHandle(url: String): Boolean = url.startsWith("jdbc:oracle")
}

object ETLUsers {
  def main(args: Array[String]): Unit = {
   
    val spark = SparkSession.builder()
      .appName("Projet Yelp ETL - Dim User FINAL")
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
      println("\n=== TRAITEMENT DE DIM_USER ===")
      println("1. Lecture de yelp.user (Lecture standard)...")
      val dfUserRaw = spark.read.jdbc(urlPG, "yelp.user", propsPG)

      println("2. Lecture de yelp.friend (Lecture partitionnée)...")
      val dfFriendRaw = spark.read.jdbc(urlPG, "yelp.friend", "spark_partition", 0, 99, 10, propsPG)

      println("3. Agrégation : Comptage des amis...")
      val dfNbAmis = dfFriendRaw.groupBy("user_id").count().withColumnRenamed("count", "calc_nb_amis")

      println("4. Jointure Users + Amis...")
      val dfUserJoined = dfUserRaw.join(dfNbAmis, Seq("user_id"), "left_outer")

      println("5. Application du schéma cible...")
      val dimUser = dfUserJoined.select(
        col("user_id").as("ID_USER"),
        col("name").as("NOM"),
        col("yelping_since").as("ANCIENNETE"),
        when(col("review_count") > 50, "Expert").otherwise("Occasionnel").as("SEGMENT_VOL"),
        col("fans").as("NB_FANS"),
        coalesce(col("calc_nb_amis"), lit(0)).as("NB_AMIS"),
        (col("fans") + (col("useful") / 10)).cast(IntegerType).as("SCORE_INFLUENCE")
      )

      println("Aperçu des données prêtes :")
      dimUser.show(5)

      println(s"6. Écriture dans Oracle table DIM_USER (User: $monLogin)...")
      dimUser.write.mode("overwrite").option("batchsize", 5000).jdbc(urlOracle, "DIM_USER", propsOracle)
      println("Succès ! Table DIM_USER chargée avec succès.")

    } catch {
      case e: Exception =>
        println("ERREUR DURANT L'ETL USER :")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
