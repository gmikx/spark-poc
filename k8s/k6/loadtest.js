// Test obciążeniowy drogą przeglądarki (k6): nginx -> JupyterHub -> start sesji -> kernel przez WebSocket -> komórki ze Sparkiem.
// Uruchamiany przez ../loadtest.py jako Job w klastrze; jeden wirtualny użytkownik = jeden student testowy (obcNN) ze swoim tokenem.
import http from "k6/http";
import { sleep } from "k6";
import exec from "k6/execution";
import { Rate, Trend } from "k6/metrics";
import { WebSocket } from "k6/websockets";

const HOST = "proxy.spark.svc.cluster.local";
const TOKENS = JSON.parse(__ENV.TOKENS);
const USERS = Object.keys(TOKENS).sort();
const CZAS = Number(__ENV.CZAS || 180);       // ile sekund każdy student liczy po starcie sesji
const ROZBIEG = Number(__ENV.ROZBIEG || 60);  // w tym czasie studenci "przychodzą" (równo rozłożeni)

const startSesji = new Trend("sesja_start", true);
const komorka = new Trend("komorka", true);
const komorkiUdane = new Rate("komorki_udane");
const sesjeUdane = new Rate("sesje_udane");

export const options = {
  insecureSkipTLSVerify: true,
  scenarios: { studenci: { executor: "per-vu-iterations", vus: USERS.length, iterations: 1, maxDuration: `${ROZBIEG + CZAS + 1200}s`, gracefulStop: "30s" } },
  thresholds: {
    sesja_start: ["p(95)<60000"],   // 95% sesji gotowych w minutę
    komorki_udane: ["rate>0.95"],
    sesje_udane: ["rate>0.95"],
  },
  summaryTrendStats: ["med", "p(95)", "max"],
};

// NetworkPolicy obejmuje świeży pod k6 dopiero po chwili: czekamy, aż nginx będzie osiągalny, zanim ruszą studenci
export function setup() {
  for (let i = 0; i < 60; i++) {
    if (http.get(`https://${HOST}/hub/health`, { tags: { name: "czekanie" } }).status === 200) return;
    sleep(1);
  }
  throw new Error("nginx nieosiągalny z poda k6");
}

// komórki notebooka: pierwsza zakłada SparkSession, potem w kółko trzy "zadania studenta"
const PIERWSZA = `
import sparkdb
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("k6").config("spark.ui.showConsoleProgress", "false").getOrCreate(); sc = spark.sparkContext
c = sparkdb.cassandra_session(); c.execute("CREATE TABLE IF NOT EXISTS k6 (id int PRIMARY KEY, v text)", timeout=60)
assert sc.parallelize(range(8), 8).count() == 8
`;
const KOMORKI = [
  ["hdfs", `
spark.range(0, 3_000_000, 1, 8).selectExpr("id", "id % 1000 AS g", "rand() AS v").write.mode("overwrite").parquet("k6")
assert spark.read.parquet("k6").groupBy("g").agg(F.avg("v"), F.count("*")).count() == 1000
`],
  ["obliczenia", `
def burn(x):
    import math
    return sum(math.sqrt(i) for i in range(1_500_000)) > 0
assert sc.parallelize(range(16), 16).map(burn).count() == 16
`],
  ["cassandra", `
for i in range(100): c.execute("INSERT INTO k6 (id, v) VALUES (%s, %s)", (i, "x" * 100))
assert len(list(c.execute("SELECT id FROM k6 LIMIT 100"))) == 100
`],
];

function uruchomKomorki(user, kernel, headers) {
  return new Promise((resolve) => {
    const session = `k6-${user}-${Date.now()}`;
    const ws = new WebSocket(`wss://${HOST}/user/${user}/api/kernels/${kernel}/channels?session_id=${session}`, null, { headers });
    let koniec = 0, numer = 0, biezaca = null, limit = null, ok = true;

    const zamknij = (udane) => {
      ok = ok && udane;
      clearTimeout(limit);
      ws.close();
      resolve(ok);
    };
    const wyslij = (nazwa, kod) => {
      biezaca = { nazwa, id: `${session}-${numer++}`, od: Date.now() };
      clearTimeout(limit);
      limit = setTimeout(() => { console.error(`${user}: komórka ${nazwa} bez odpowiedzi przez 600 s`); komorkiUdane.add(false, { komorka: nazwa }); zamknij(false); }, 600000);
      ws.send(JSON.stringify({
        header: { msg_id: biezaca.id, msg_type: "execute_request", session, username: user, version: "5.3" },
        parent_header: {}, metadata: {}, channel: "shell",
        content: { code: kod, silent: false, store_history: false, user_expressions: {}, allow_stdin: false, stop_on_error: false },
      }));
    };
    const nastepna = () => {
      if (biezaca && biezaca.nazwa === "stop") return zamknij(true);
      if (Date.now() >= koniec && numer > KOMORKI.length) return wyslij("stop", "spark.stop()");
      const [nazwa, kod] = KOMORKI[(numer - 1) % KOMORKI.length];
      wyslij(nazwa, kod);
    };

    ws.onopen = () => { koniec = Date.now() + CZAS * 1000; wyslij("start_sparka", PIERWSZA); };
    ws.onerror = (e) => { console.error(`${user}: websocket ${e.error}`); zamknij(false); };
    ws.onmessage = (e) => {
      if (typeof e.data !== "string") return;
      const m = JSON.parse(e.data);
      if (m.msg_type !== "execute_reply" || !biezaca || m.parent_header.msg_id !== biezaca.id) return;
      const udana = m.content.status === "ok";
      if (biezaca.nazwa !== "stop") {
        komorka.add(Date.now() - biezaca.od, { komorka: biezaca.nazwa });
        komorkiUdane.add(udana, { komorka: biezaca.nazwa });
      }
      if (!udana) console.error(`${user}: ${biezaca.nazwa}: ${m.content.ename}: ${String(m.content.evalue).slice(0, 300)}`);
      if (!udana && biezaca.nazwa === "start_sparka") return zamknij(false);
      ok = ok && udana;
      nastepna();
    };
  });
}

export default async function () {
  const nr = exec.vu.idInTest - 1;
  const user = USERS[nr % USERS.length];
  const headers = { Authorization: `token ${TOKENS[user]}`, "Content-Type": "application/json" };
  const api = (name) => ({ headers, tags: { name } });
  const base = `https://${HOST}`;
  sleep((ROZBIEG * nr) / USERS.length);

  const t0 = Date.now();
  const spawn = http.post(`${base}/hub/api/users/${user}/server`, null, { ...api("start sesji"), timeout: "300s" });
  let gotowa = false;
  while (!gotowa && [201, 202, 400].includes(spawn.status) && Date.now() - t0 < 300000) {
    const r = http.get(`${base}/hub/api/users/${user}`, api("stan sesji"));
    const server = r.status === 200 ? (r.json().servers || {})[""] : undefined;
    gotowa = Boolean(server && server.ready);
    if (!gotowa) sleep(2);
  }
  if (!gotowa) {
    console.error(`${user}: sesja nie wystartowała (HTTP ${spawn.status})`);
    sesjeUdane.add(false);
    return;
  }
  startSesji.add(Date.now() - t0);

  let kernel = null;
  for (let i = 0; i < 10 && !kernel; i++) {
    const r = http.post(`${base}/user/${user}/api/kernels`, JSON.stringify({ name: "python3" }), api("nowy kernel"));
    if (r.status === 201) kernel = r.json().id; else sleep(2);
  }
  sesjeUdane.add(kernel ? await uruchomKomorki(user, kernel, headers) : false);
  http.del(`${base}/hub/api/users/${user}/server`, null, api("stop sesji"));
}
