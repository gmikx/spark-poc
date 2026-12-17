// Plugin Sparka 3.5 (spark.plugins=KrbTokenPlugin) dla klastra standalone z HDFS z Kerberosem.
// Spark standalone nie zarządza tokenami delegacyjnymi (robi to tylko dla YARN/Kubernetes), więc executory nie mają tożsamości studenta.
// Sterownik (uwierzytelniony biletem studenta) pobiera tokeny delegacyjne HDFS i odświeża je co spark.krb.tokens.refreshInterval;
// executory pobierają je od sterownika przy starcie i potem co spark.krb.tokens.pollInterval, i dodają do swojego UGI.
// Bez Kerberosa (hadoop.security.authentication=simple) plugin nic nie robi.
//
// OGRANICZENIE (patrz README): wszystkie executory na workerze działają pod jednym kontem systemowym, a RPC sterownika nie ma
// spark.authenticate (na standalone sekret jest wspólny dla klastra), więc to zabezpieczenie pośrednie, nie izolacja.
//
// Kompilacja (Dockerfile spark-node): javac -cp "/opt/spark/jars/*" -d out KrbTokenPlugin.java && jar cf krb-token-plugin.jar -C out .
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.Credentials;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.spark.SparkContext;
import org.apache.spark.api.plugin.*;

public class KrbTokenPlugin implements SparkPlugin {
  static byte[] ser(Credentials c) throws Exception {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    c.writeTokenStorageToStream(new DataOutputStream(b));
    return b.toByteArray();
  }

  static ScheduledExecutorService daemon(String name) {
    return Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, name);
      t.setDaemon(true);
      return t;
    });
  }

  static void log(String m) { System.err.println("KrbTokenPlugin: " + m); }

  @Override public DriverPlugin driverPlugin() {
    return new DriverPlugin() {
      volatile byte[] tokens = new byte[0];
      Configuration hc;
      String[] extraFs;

      private void fetch() throws Exception {
        UserGroupInformation ugi = UserGroupInformation.getCurrentUser();
        // bilet w pamięci podręcznej mógł zostać odnowiony przez pętlę kinit; wczytujemy go ponownie
        if (ugi.hasKerberosCredentials() && !UserGroupInformation.isLoginKeytabBased()) ugi.reloginFromTicketCache();
        Credentials creds = new Credentials();
        FileSystem fs = FileSystem.get(hc);
        fs.addDelegationTokens(ugi.getShortUserName(), creds);
        for (String uri : extraFs) {
          if (uri.isEmpty()) continue;
          Path p = new Path(uri.trim());
          p.getFileSystem(hc).addDelegationTokens(ugi.getShortUserName(), creds);
        }
        tokens = ser(creds);
        log("driver: tokeny=" + creds.numberOfTokens() + " user=" + ugi.getShortUserName());
      }

      @Override public Map<String, String> init(SparkContext sc, PluginContext ctx) {
        hc = sc.hadoopConfiguration();
        UserGroupInformation.setConfiguration(hc);
        if (!UserGroupInformation.isSecurityEnabled()) return Collections.emptyMap();
        extraFs = sc.getConf().get("spark.kerberos.access.hadoopFileSystems", "").split(",");
        try {
          fetch();
        } catch (Exception e) {
          throw new RuntimeException("KrbTokenPlugin: nie udalo sie pobrac tokenow (brak waznego biletu Kerberos? sprawdz klist)", e);
        }
        long every = sc.getConf().getTimeAsSeconds("spark.krb.tokens.refreshInterval", "6h");
        daemon("krb-token-refresh").scheduleWithFixedDelay(() -> {
          try { fetch(); } catch (Throwable e) { log("driver: odswiezenie tokenow nie powiodlo sie: " + e); }
        }, every, every, TimeUnit.SECONDS);
        return Collections.emptyMap();
      }

      @Override public Object receive(Object msg) { return tokens; }
    };
  }

  @Override public ExecutorPlugin executorPlugin() {
    return new ExecutorPlugin() {
      private UserGroupInformation ugi;

      private void pull(PluginContext ctx) throws Exception {
        byte[] t = (byte[]) ctx.ask("tokens");
        if (t.length == 0) return;
        Credentials c = new Credentials();
        c.readTokenStorageStream(new DataInputStream(new ByteArrayInputStream(t)));
        ugi.addCredentials(c);
        UserGroupInformation login = UserGroupInformation.getLoginUser();
        if (login != ugi) login.addCredentials(c);
        log("executor: tokeny=" + c.numberOfTokens());
      }

      @Override public void init(PluginContext ctx, Map<String, String> extra) {
        Configuration hc = new Configuration();
        UserGroupInformation.setConfiguration(hc);
        if (!UserGroupInformation.isSecurityEnabled()) return;
        try {
          ugi = UserGroupInformation.getCurrentUser();
          pull(ctx);
          long every = ctx.conf().getTimeAsSeconds("spark.krb.tokens.pollInterval", "10m");
          daemon("krb-token-poll").scheduleWithFixedDelay(() -> {
            try { pull(ctx); } catch (Throwable e) { log("executor: pobranie tokenow nie powiodlo sie: " + e); }
          }, every, every, TimeUnit.SECONDS);
        } catch (Exception e) { throw new RuntimeException(e); }
      }
    };
  }
}
