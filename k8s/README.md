# Stos na Kubernetesie (k3s)

To samo środowisko co przy Compose (`../stack.sh`), ale sesje studentów i executory Sparka są podami w osobnych przestrzeniach nazw.

```
./stack.sh up | start | stop | status | logs <usługa> | down | kubectl ...
./test-izolacji.sh <atakujący> <ofiara>   # obaj z uruchomioną sesją
```
Konfiguracja: ten sam `compose/.env`. Obrazy buduje Compose (te same pliki `compose/`), `stack.sh` importuje je do k3s.

## Panel klastra i test obciążeniowy
- **Headlamp:** `/admin/headlamp/` (logowanie jak do pozostałych paneli). Tylko odczyt, bez sekretów.
- **Test k6:** `./stack.sh loadtest 15` (opcje `--czas`, `--rozbieg`). k6 przechodzi drogą przeglądarki: nginx, hub, start sesji, kernel przez
  WebSocket, komórki ze Sparkiem, HDFS i Cassandrą. Na żywo w Grafanie (pulpit "Test obciążeniowy"), raport HTML w `<DANE>/k8s/k6/`.
  Na czas testu hub przyjmuje konta `obcNN` bez LDAP (tylko przez tokeny, z terminem ważności); po teście są usuwane z danymi.
- `./test-obciazenie.py <login>` to prostszy test samego klastra (bez huba i nginx).

## Co jest inaczej niż w Compose
- **Nie ma mastera ani workerów Sparka.** Executory to pody w przestrzeni studenta (tworzy je sterownik w sesji lub na bramce SSH),
  z limitami na studenta (`STUDENT_MAX_MEMORY`, `EXECUTOR_MEMORY`, `EXECUTOR_MAX`: domyślnie 2 executory). Nie ma więc strony `/admin/spark/`; executory widać w panelu
  topologii i w Grafanie.
- **Izolacja:** osobna przestrzeń nazw, RBAC, Pod Security `restricted`, NetworkPolicy, w podzie tylko własny katalog domowy.
  Tokeny HDFS rozdaje executorom sam Spark (wtyczka `KrbTokenPlugin` nie jest używana).
- Przy PySparku w komórce pojawia się linia `Setting spark.hadoop.yarn.resourcemanager.principal to <login>` (wypisuje ją `SparkSubmit`).
- Usługi platformy mają priorytet chroniący je przed OOM; dla nich rezerwowana jest pamięć (`K8S_RESERVED_MEMORY`).

## Bez zmian
Logowanie LDAP i grupa `sparkusers`, `~/przyklady`, `connection.json`, keytaby w katalogach domowych, HDFS (katalogi `/user/<login>`
mają prawa 755: inni mogą czytać), Cassandra i Neo4j, panele `/admin/*`, adresy i porty.

## Przełączenie z Compose
Przerywa pracę (sesje studentów się kończą). Dane zostają w tych samych katalogach `DATA_DIR`.
```
cd ..  && ./stack.sh down                  # zatrzymuje Compose, wolumeny zostają
cd k8s && ./migrate.sh volumes <DATA_DIR>  # keytaby usług, klucze SSH, Grafana
./stack.sh up
```
Powrót: `cd k8s && ./stack.sh down`, potem `cd .. && ./stack.sh up`.

## Ograniczenia
- k3s działa jako **kontener uprzywilejowany** (w praktyce root na hoście), a kubelet ustawia `vm.overcommit_memory=1`,
  `kernel.panic=10`, `kernel.panic_on_oops=1` dla całej maszyny. Docelowo klaster powinien prowadzić administrator.
- Jeden węzeł. Dodatkowe węzły (`compose.cluster.yaml`, tunel WAN) i symulowany NFS nie mają odpowiednika.
- Wszystkie pody dzielą jądro hosta.
