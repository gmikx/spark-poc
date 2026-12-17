import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._
Files.list(Paths.get("/opt/spark/jars")).iterator.asScala
  .filter(_.toString.endsWith(".jar")).foreach(p => interp.load.cp(os.Path(p)))
// Konfiguracja Hadoopa (core-site.xml i hdfs-site.xml z XInclude Kerberosa) musi być na classpath kernela, inaczej klient HDFS działa bez Kerberosa
interp.load.cp(os.Path("/opt/spark/conf"))
// Nakładka Kerberos (plik z wolumenu krb-conf, jego brak = bez zmian): ustawienia Sparka, których kernel nie czyta ze spark-defaults.conf
val krbSparkConf = Paths.get("/etc/krb5/spark-krb.conf")
if (Files.isReadable(krbSparkConf))
  Files.readAllLines(krbSparkConf).asScala.map(_.trim).filter(l => l.nonEmpty && !l.startsWith("#")).foreach { l =>
    val kv = l.split("\\s+", 2)
    if (kv.length == 2) System.setProperty(kv(0), kv(1).trim)
  }
interp.configureCompiler(_.settings.nowarn.value = true)
@
import org.apache.spark.sql.SparkSession
lazy val spark: SparkSession = SparkSession.builder().getOrCreate()
lazy val sc = spark.sparkContext

// Typowane Dataset z case class zdefiniowaną w komórce: Spark musi znać obiekt komórki (OuterScopes), inaczej NullPointerException.
// Hook dopisuje rejestrację na początku każdej komórki, która definiuje case class.
import almond.api.JupyterApi
kernel.addExecuteHook(new JupyterApi.ExecuteHook {
  def hook(code: String) =
    Right(if (code.contains("case class")) "org.apache.spark.sql.catalyst.encoders.OuterScopes.addOuterScope(this); " + code else code)
})
