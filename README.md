# PoC: Spark 4 + JupyterHub + Cassandra + Neo4j w Docker Compose

Pełne podsumowanie PoC (architektura, wyniki, pytania): [PODSUMOWANIE.md](PODSUMOWANIE.md).

Cel: sprawdzić, czy zestaw w ogóle działa razem (wersje, sieć driver ↔ executor, kernel Scala, connectory) i jak wygląda model „kontener na studenta". Nie jest to wersja docelowa: zamiast LDAP jest wspólne hasło, zamiast NFS jest lokalny wolumen, a Hub ma dostęp do gniazda Dockera.

## Szybki start (jedna komenda)

Wymagania: Docker (Desktop lub Engine z `docker compose` v2), ok. 6 GB RAM dla Dockera, ok. 10 GB na dysku.

```bash
git clone https://github.com/gmikx/spark-poc.git
cd spark-poc/compose
./demo.sh
```

Skrypt tworzy `.env`, buduje obrazy i uruchamia cały stos (JupyterHub z LDAP, Spark, Cassandra, Neo4j, dashboard topologii). Pierwszy raz trwa to kilka do kilkunastu minut. Na końcu wypisuje adresy i konta:

| Usługa | Adres |
|---|---|
| JupyterHub | http://localhost:8000 (`4alice` / `alice123` jako admin, `4bob` / `bob123`) |
| Dashboard topologii | http://localhost:8088 |
| Spark Master UI | http://localhost:8080 |

Domyślnie `demo.sh` startuje też **dodatkowy node obliczeniowy**: osobny kontener w osobnej sieci Dockera, który łączy się z klastrem tak jak zdalna maszyna, przez tunel L3 (wss → ssh), i dopiero tam dostaje adres `10.77.0.200`. W Spark Master UI i w dashboardzie widać wtedy dwóch workerów, a executory zadań trafiają na oba. Można to wyłączyć opcją `--no-node` (mniej RAM-u).

Pozostałe komendy: `./demo.sh --nfs` (dodatkowo symulowany NFS), `./demo.sh status`, `./demo.sh down` (zatrzymanie), `./demo.sh clean` (zatrzymanie i usunięcie danych). Dokładanie zdalnych node'ów wymaga serwera z `compose.cluster.yaml` (patrz niżej).

## Instalacja na serwerze (`stack.sh`)

Odpowiednik `demo.sh` dla instalacji na stałe (LDAP + NFS, porty domyślnie z `BIND_ADDR`, patrz `.env.example`):

```bash
cp compose/.env.example compose/.env     # ustaw własne hasła i BIND_ADDR=127.0.0.1
./stack.sh up            # pierwsze uruchomienie (buduje obrazy)
./stack.sh status        # kontenery, workery Spark, sesje studentów
./stack.sh stop          # zatrzymanie (dane zostają); ./stack.sh start wznawia
```

`stack.sh` dba o kolejność (serwer NFS musi działać przed hubem) i usuwa kontenery sesji studentów przy zatrzymaniu. Zestaw plików compose można zmienić w `.env` (`STACK_FILES`). Skrypt leży w korzeniu repo, a `.env` w `compose/`.

## Uruchomienie (ręcznie, wersja bez LDAP)

```bash
cd compose
docker compose up -d --build
```

| Usługa | Adres |
|---|---|
| JupyterHub | http://localhost:8000 (użytkownicy `alice`, `bob`, `admin`; hasło `poc`) |
| Spark Master UI | http://localhost:8080 |
| Neo4j Browser | http://localhost:7474 (`neo4j` / `pocpassword`) |

Parametry (zasoby, hasła, lista użytkowników) są w zmiennych środowiskowych, patrz `compose.yaml` i `.env.example`. Zatrzymanie: `docker compose down` (dodaj `-v`, żeby usunąć dane).

## Architektura PoC

```mermaid
flowchart LR
    B[przeglądarka] -->|:8000| H[jupyterhub<br/>DockerSpawner]
    H -->|docker.sock| U1[spark-user-alice]
    H -->|docker.sock| U2[spark-user-bob]
    U1 & U2 -->|driver ↔ executor| M[spark-master] --> W[spark-worker]
    U1 & U2 --> C[(cassandra)]
    U1 & U2 --> N[(neo4j)]
```

Jeden obraz `spark/spark-node` służy jako master, worker i serwer użytkownika. Dzięki temu Spark, Java i Python są identyczne wszędzie. To ważne, bo PySpark wymaga zgodnej wersji Pythona na driverze i w executorach.

## Wyniki testów (Spark 3.5.9, Java 17, Python 3.10, Scala 2.12.18)

| Test | Wynik |
|---|---|
| Start całego stosu | działa |
| JupyterHub tworzy kontener per użytkownik z limitem RAM/CPU | działa |
| PySpark: driver w kontenerze studenta, executory na workerze | działa, w tym UDF w Pythonie |
| Kernel Scala (Almond 0.14.1, Scala 2.12.18) + Spark 3.5 na klastrze | działa, o ile do classpath dodać jary z `/opt/spark/jars` (patrz niżej) |
| Cassandra z Pythona (`cassandra-driver`) | działa |
| Neo4j z Pythona (`neo4j`) | działa |
| Connector Cassandry `spark-cassandra-connector_2.13:3.5.1` na Sparku 4.0.0 | **odczyt i zapis działają** w prostym teście. Connector nie ma oficjalnego wydania dla Sparka 4 (najnowszy 3.5.1 z czerwca 2024), więc to ryzyko na dalszą metę |
| Connector Neo4j `6.0.0_for_spark_4` | działa (odczyt zapytania) |

### Scala w Jupyterze

Zwykłe `import $ivy.org.apache.spark::spark-sql:4.0.0` często powoduje konflikty classpath. Zadziałało podejście z jarami klastra:

```scala
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._
Files.list(Paths.get("/opt/spark/jars")).iterator.asScala
  .filter(_.toString.endsWith(".jar")).foreach(p => interp.load.cp(os.Path(p)))
```

Potem normalne `SparkSession.builder()...getOrCreate()`. Warto to wstawić do startowej komórki kernela lub konfiguracji Almonda, żeby studenci tego nie robili ręcznie.

## Ograniczenia i rzeczy do zrobienia

- Brak LDAP (wspólne hasło). Docelowo `ldapauthenticator` i grupa LDAP kursu.
- Katalog domowy to wolumen Dockera. Docelowo NFS z `--user <uid>:<gid>` z LDAP (patrz `PODSUMOWANIE.md`).
- Konta w Cassandrze i Neo4j nie są tworzone automatycznie (hook po logowaniu).
- Brak TLS i reverse proxy.
- Test zasobów: nie sprawdzano zachowania przy 16 równoległych sesjach. Obecnie `spark.cores.max=1` na aplikację, worker ma 2 rdzenie i 2 GB (pod laptop z 8 GB dla Dockera).
- Connectory Cassandry i Neo4j są pobierane z Mavena w czasie działania (`spark.jars.packages`). W docelowym środowisku lepiej zawrzeć jary w obrazie.
- Hub z gniazdem Dockera to ryzyko bezpieczeństwa (socket proxy lub rootless Docker w wersji docelowej).

## Wersja z LDAP (`compose.ldap.yaml`)

Nakładka na podstawowy `compose.yaml`. Używa tych samych obrazów i wolumenów. Dochodzi tylko `osixia/openldap` (ok. 370 MB), a obraz huba dostaje dodatkową bibliotekę (`jupyterhub-ldapauthenticator`) w tej samej konfiguracji (`AUTH_MODE=ldap`).

```bash
cd compose
docker compose -f compose.yaml -f compose.ldap.yaml up -d --build
# powrót do wersji bez LDAP:
docker compose up -d --build jupyterhub   # i: docker compose rm -sf openldap
```

Konta testowe (naśladują układ z Taurusa: login `4nazwisko`, UID `<rok><numer>`, GID rocznika, home `/home/stud<rok>/<login>`):

| Login | Hasło | W grupie dostępu (`sparkusers`) | UID:GID |
|---|---|---|---|
| `4alice` (admin Huba) | `alice123` | tak | 2024001:2024 |
| `4bob` | `bob123` | tak | 2024002:2024 |
| `4carol` | `carol123` | **nie** (ma być odrzucona) | 2023017:2023 |

### Co działa (przetestowane)

| Test | Wynik |
|---|---|
| Logowanie `4alice` i `4bob` | działa |
| `4carol` (poprawne hasło, brak w grupie dostępu) i złe hasło | odrzucone |
| Kontener studenta uruchamiany z UID:GID z LDAP | działa (`uid=2024001(4alice) gid=2024(g2024)`) |
| Katalog domowy `/home/stud2024/<login>` na wspólnym wolumenie, pliki z właściwym właścicielem | działa (symuluje NFS) |
| PySpark (+UDF), kernel Scala, connectory Cassandry i Neo4j jako zwykli użytkownicy | działa |

### Kto może się zalogować (autoryzacja po stronie serwera)

LDAP służy tylko do **uwierzytelnienia** (login i hasło). O dostępie do JupyterHuba i bramki SSH decyduje **grupa systemowa na serwerze** (domyślnie `sparkusers`, zmienna `ACCESS_GROUP`). Hub i bramka czytają plik `group` hosta przy każdym logowaniu, więc zmiana członkostwa działa od razu, bez restartu. Administratorzy z `HUB_ADMINS` mają dostęp zawsze. Przynależność do grup LDAP nie jest używana.

Na serwerze (jednorazowo `sudo ~/scripts/04-host-nss-ldap.sh`, który instaluje `nslcd` i dodaje `ldap` do NSS na hoście, żeby system znał użytkowników z LDAP) i w `compose/.env` ustawiamy `HOST_ETC_DIR=/etc`. Potem zarządzanie to zwykłe komendy:

```bash
sudo groupadd sparkusers            # raz
sudo usermod -aG sparkusers 4bob    # dodanie dostępu
sudo gpasswd -d 4bob sparkusers     # odebranie dostępu
getent group sparkusers             # kto ma dostęp
```

Hub czyta plik `/etc` hosta (tylko do odczytu), a w bramce SSH ten katalog jest niedostępny dla zwykłych użytkowników sesji (czyta go tylko root). W demo (`HOST_ETC_DIR` niezmienione) rolę grupy pełni plik `compose/access/demo-etc/group`.

### Dostęp przez SSH do własnego katalogu domowego (`compose.ssh.yaml`)

Kontener `ssh-gateway` (port `SSH_PORT`, domyślnie 2222) uwierzytelnia przez ten sam LDAP, stosuje tę samą grupę dostępu (plus administratorzy) i montuje ten sam `/home` co notebooki. Użytkownik wchodzi jako własny UID z LDAP do `/home/stud<rok>/<login>`:

```bash
ssh -p 2222 4bob@localhost     # na serwerze przez tunel SSH (BIND_ADDR=127.0.0.1); udostępnienie w sieci: SSH_BIND_ADDR
```

W sesji są Python z PySparkiem, Java i sterowniki Cassandry i Neo4j, więc własne skrypty działają tak jak w notebooku. Logowanie zakłada (idempotentnie) konto w Cassandrze i zapisuje `~/.config/spark/connection.json` (prawa 600) z danymi dostępu:

```python
import json, os
cfg = json.load(open(os.path.expanduser("~/.config/spark/connection.json")))
import sparkdb                              # pomocnik z obrazu: protokół i polityka równoważenia ustawione, bez ostrzeżeń sterownika
session = sparkdb.cassandra_session()       # sesja w Twoim keyspace
from neo4j import GraphDatabase
n = cfg["neo4j"]
driver = GraphDatabase.driver(n["uri"], auth=(n["user"], n["password"]))
```

Ten sam plik (i te same zmienne `CASSANDRA_*`, `NEO4J_*`) dostają też notebooki. Hub i bramka korzystają ze wspólnej logiki (`provision/spark_provision.py`). Porty baz są też publikowane na `BIND_ADDR` (Cassandra 9042, Neo4j 7687 i 7474), więc z laptopa można połączyć się przez tunel SSH.

### Neo4j jako silnik obliczeń (Graph Data Science)

Neo4j Community ma jedną bazę i **nie ma ról ani uprawnień**: każde konto ma pełne prawa (sprawdzone: zwykłe konto może zmienić hasło `neo4j`, usunąć je i usunąć cudze konta), więc izolacji studentów nie da się wymusić. Dlatego każdy student ma **własne konto** `u<login>` (hasło wyliczane z sekretu, jak w Cassandrze; zakłada je hub przy starcie sesji i bramka SSH przy logowaniu), a hasło administratora (`neo4j`, `NEO4J_PASSWORD` w `.env`) zna tylko hub i bramka. To chroni przed przypadkowym zepsuciem wspólnego konta (ktoś zmieni hasło wg tutoriala i psuje je wszystkim): zmiana hasła własnego konta psuje je tylko właścicielowi i naprawia się przy następnym starcie sesji lub logowaniu SSH. Nie chroni przed celowym działaniem (zwykłe konto może zmienić hasło administratora lub usunąć konta). Gdyby hasło administratora kiedyś trafiło do studentów (np. wspólne konto sprzed wdrożenia kont własnych), zmienia je `./stack.sh neo4j-rotate-password` (losowe hasło, zapis do `.env`, odtworzenie huba i bramki, więc sesje studentów się kończą; konta studentów zostają). Dane w Neo4j traktujemy jako tymczasowe, wejście do obliczeń. Rozdzielenie danych robi konwencja: grafy projekcji GDS (w pamięci) nazywa się z prefiksem studenta (`graph_prefix` w `connection.json` i zmienna `NEO4J_GRAPH_PREFIX`, np. `u4bob_siec`), a etykiety węzłów warto poprzedzać tym samym prefiksem. Biblioteka GDS (wersja Community) jest instalowana przy pierwszym starcie kontenera (wymaga dostępu do internetu) i trzymana w wolumenie `neo4j-plugins`. Sprawdzone: `gds.graph.project`, `gds.pageRank.stream`, `gds.wcc.stream`. Wersja Community ma ograniczenia (m.in. współbieżność do 4 wątków). Jest to rozdzielenie konwencjonalne, a nie wymuszone: student może zobaczyć i zmienić cudze dane.

### Cztery workery Sparka i limity na studenta

`compose.yaml` zawiera `spark-worker` .. `spark-worker-4` (każdy po `SPARK_WORKER_CORES` rdzeni i `SPARK_WORKER_MEMORY` pamięci z `.env`). Przykład dla VM 24 rdzenie / 125 GB (spark0): `SPARK_WORKER_CORES=4`, `SPARK_WORKER_MEMORY=14g` (razem 16 rdzeni i 56 GB, reszta dla baz, HDFS, huba i sesji studentów). Wolumeny `spark-local-worker3` i `-worker4` wymagają katalogów w `DATA_DIR` (patrz `compose.data.yaml`).

Limit jednej aplikacji studenta wynika z `singleuser/spark-defaults.conf` (`spark.cores.max`, `spark.dynamicAllocation.maxExecutors`, `spark.executor.memory`), a nie z rozmiaru maszyny: większy klaster obsługuje więcej studentów naraz, a nie daje jednej aplikacji więcej mocy. Kontener sesji ma limity `USER_MEM_LIMIT` i `USER_CPU_LIMIT` (domyślnie 4G i 2 rdzenie).

### Nazwa klastra Cassandry

Nazwa (domyślnie `Spark Cluster`, zmienna `CASSANDRA_CLUSTER_NAME`) widać m.in. w banerze `cqlsh` ("Connected to Spark Cluster at ..."). Jest zapisana w konfiguracji **i** w danych bazy (`system.local`), a Cassandra odmawia startu, gdy się różnią (`Saved cluster name ... != configured name ...`, kod 100; przy `restart: always` pętla restartów). Dlatego na istniejącej bazie nazwy nie zmienia się samą zmienną: `./stack.sh cassandra-rename` najpierw zmienia nazwę zapisaną w danych (zapytaniem CQL, hasło administratora trafia do `cqlsh` plikiem, nie argumentem), robi `nodetool flush system`, a potem odtwarza kontener z nową konfiguracją. Dane zostają, baza jest niedostępna ok. minuty. To samo robi automatycznie początek `./stack.sh up`, więc wdrożenie po zmianie nazwy w compose nie zostawi Cassandry w pętli. Na świeżej instalacji nic nie trzeba robić.

### CQL z terminala (`cqlsh`)

W obrazie jest `cqlsh` 6.2.2 (pakiet z PyPI, działa z Cassandrą 5.0). Polecenie `cqlsh` to nakładka (`singleuser/cqlsh-wrapper`): czyta host, użytkownika, hasło i keyspace z `~/.config/spark/connection.json` i uruchamia `cqlsh-real` w swoim keyspace. Argumenty przechodzą dalej (`cqlsh -e "..."`, `cqlsh -f skrypt.cql`). Hasło trafia do `cqlsh` przez tymczasowy plik w katalogu `700` (usuwany przy wyjściu), a nie przez argumenty, bo na bramce SSH procesy innych użytkowników są widoczne w `ps`. Rola studenta ma uprawnienia tylko we własnym keyspace (cudzy i `system_auth` zwracają `Unauthorized`). Przy starcie `cqlsh` wypisuje ostrzeżenie, że został zbudowany dla 5.0.0, a serwer to 5.0.9; jest kosmetyczne.

### Neo4j Browser (`/neo4j/`)

Interfejs WWW Neo4j jest dostępny pod `https://<PUBLIC_HOST>/neo4j/`, przez ten sam nginx co hub, bez nowego portu i certyfikatu (`proxy/nginx.conf.template`):
- strona Browsera idzie przez `/neo4j/` -> `neo4j:7474/browser/` (zasoby mają ścieżki względne). Wejście bez parametrów przekierowuje na `?connectURL=bolt+s://<host>:<port>`, więc formularz ma gotowy adres (za tunelem zostaje jego port, inaczej 443);
- Browser łączy się z bazą przez Bolt/WebSocket na ścieżce `/` tego samego hosta. Nginx odróżnia ten ruch od hubowego po nagłówku `Upgrade: websocket` na `/` (`map $root_upstream`) i kieruje go do `neo4j:7687`. Hub nie przyjmuje WebSocketów na `/`, więc nic się nie koliduje;
- Neo4j 5.26 wysyła nagłówek CSP, który blokuje jego własne skrypty inline (pusta strona), dlatego dla `/neo4j/` nginx podmienia go na łagodniejszy (skrypty inline dozwolone, bez domen telemetrii, ramki nadal zabronione);
- logowanie: własne konto studenta i hasło ze `~/.config/spark/connection.json` (klucz `neo4j` → `user` i `password`). Brak bramki LDAP przed stroną i WebSocketem (przeglądarka nie obsłuży Basic auth na WebSockecie), więc dostępem rządzi wyłącznie hasło Neo4j (własne hasło studenta; hasła administratora studenci nie znają), a baza i tak jest wspólna (patrz sekcja o Neo4j). Przy pierwszym połączeniu Neo4j pokazuje własne okno promocyjne Aura, które trzeba zamknąć.

### Przykłady Neo4j (`~/przyklady/`)

Oprócz `Spark_HDFS_Cassandra_Neo4j.ipynb` są dwa notebooki o grafach. `Neo4j_Cypher.ipynb` uczy języka Cypher krok po kroku na małym grafie (osoby, filmy, znajomości): tworzenie węzłów i relacji (`CREATE` kontra `MERGE`), zapytania ze wzorcami, agregacje, ścieżki o zmiennej długości i `shortestPath`, zmiany i usuwanie, indeksy i ograniczenia unikalności z `EXPLAIN`/`PROFILE`, algorytmy GDS (WCC, PageRank) oraz zapis i odczyt grafu z DataFrame Sparka przez konektor. `Neo4j_vs_Spark_graf.ipynb` porównuje Neo4j i Sparka na syntetycznym grafie społecznościowym (domyślnie ok. 100 tys. węzłów i 1 mln krawędzi): trawersowanie od jednego węzła (znajomi do k kroków, najkrótsza ścieżka) i agregacje po całym grafie (rozkład stopni, zliczenie krawędzi po grupach). Spark liczy BFS na zwykłych złączeniach DataFrame, bez GraphFrames. Notebook mierzy czasy wielokrotnie (mediana i rozstęp), sprawdza zgodność wyników, osobno podaje czas ładowania do obu systemów, a werdykty wylicza z pomiarów. W teście lokalnym (Mac, Docker) Neo4j był szybszy w trawersowaniu o rzędy wielkości (dziesiątki do setek razy, dokładne mnożniki zmieniają się między uruchomieniami), a Spark w agregacjach po całym grafie (kilka razy), bo zapytanie Cypher w wersji Community działa w jednym wątku. Oba notebooki działają na wspólnej bazie Neo4j, więc wszystkie etykiety, typy relacji, indeksy, ograniczenia i projekcje GDS mają prefiks użytkownika (`graph_prefix`), a na końcu sprzątają po sobie. Notebook 2 ładuje ok. miliona krawędzi do współdzielonej bazy (heap 1 GB), więc nie testowaliśmy jednoczesnego uruchomienia przez wielu studentów.

### Środowisko studenta: nazwa hosta i powłoka

- Prompt pokazuje `login@spark0` zarówno w terminalu Jupytera, jak i na bramce SSH. Nazwę ustawia `STUDENT_HOSTNAME` (domyślnie `spark0`): `hostname` bramki w `compose.ssh.yaml` i `extra_create_kwargs` spawnera w `hub/jupyterhub_config.py`.
- zsh z oh-my-zsh (motyw `gentoo`) jest zainstalowany **raz w obrazie**: `/opt/oh-my-zsh` (przypięty commit `OMZ_REF`) i wspólna konfiguracja `/etc/zsh/zshrc` (`singleuser/zshrc`). Użytkownik trzyma tylko własny cache i historię w `~`. Własne ustawienia: `~/.zshrc` (wczytywany po konfiguracji wspólnej).
- Terminal Jupytera uruchamia zsh przez `SHELL=/usr/bin/zsh`. Na SSH powłoka w LDAP to `/bin/bash`, więc `ssh/zz-zsh.sh` (`/etc/profile.d`) po załadowaniu środowiska przekazuje interaktywną sesję do zsh. `NO_ZSH=1 ssh ...` zostawia bash, a polecenia nieinteraktywne (`ssh host polecenie`) zawsze działają w bash.
- Pusty `~/.zshrc` tworzony jest automatycznie, bo bez niego zsh uruchamia kreator `zsh-newuser-install` przy pierwszym wejściu.

### Znaleziska, które mogą dotyczyć prawdziwego środowiska

1. **Login zaczynający się od cyfry** (`4giza`) jest domyślnie odrzucany przez `ldapauthenticator` (`valid_username_regex`). Trzeba rozluźnić wyrażenie regularne. Zrobione w konfiguracji.
2. **Wpisy LDAP są czytelne tylko dla właściciela i admina** (ACL w `ldap/02-security.ldif`), więc hub i bramka SSH czytają UID, GID i katalog domowy kontem serwisowym (w PoC: admin LDAP, docelowo konto tylko do odczytu). Przynależność do grup LDAP nie jest używana, patrz sekcja o autoryzacji.
3. **Dowolny UID bez wpisu w `/etc/passwd` w kontenerze** psuje Sparka. Java widzi `user.home=?`, a Hadoop zgłasza `invalid null input: name`. Rozwiązanie w PoC: `libnss-wrapper` oraz pliki passwd/group generowane przez Hub przy starcie sesji. W produkcji alternatywą jest SSSD udostępniony do kontenera lub uruchamianie kontenerów z passwd z hosta.
4. **Katalog roboczy kontenera** musi być zapisywalny dla UID studenta (Spark tworzy `artifacts` w bieżącym katalogu). Ustawiony na home użytkownika.
5. **Konfiguracja Huba nie może leżeć w wolumenie `hub-data`**, bo Docker kopiuje do nowego wolumenu zawartość obrazu tylko raz i późniejsze zmiany obrazu są ignorowane. Config trafił do `/etc/jupyterhub/`.

### Automatyczne konta w Cassandrze

Nakładka włącza w Cassandrze `PasswordAuthenticator` i `CassandraAuthorizer`. Hook huba przy starcie sesji (idempotentnie):
1. tworzy rolę `u<login>` (np. `u4alice`, jak `u4nazwisko` w Postgresie na Pascalu) z hasłem wyliczonym jako HMAC z sekretu huba (nie trzeba nigdzie przechowywać haseł),
2. tworzy keyspace o tej samej nazwie i nadaje roli uprawnienia tylko do niego. Prefiks `u` jest celowy: nazwa zaczynająca się od cyfry (`4alice`) działa, ale w CQL trzeba ją ujmować w cudzysłów (`SELECT * FROM "4alice".notes`), a bez cudzysłowu jest błąd składni. To pytanie do administratora (26),
3. przekazuje do kontenera studenta `CASSANDRA_USER`, `CASSANDRA_PASSWORD`, `CASSANDRA_KEYSPACE` (+ `CASSANDRA_HOST`).

Przetestowane: student czyta i pisze we własnym keyspace (z Pythona i przez connector Sparka z `spark.cassandra.auth.*`), a próba odczytu cudzego keyspace i utworzenia nowego jest odrzucana (`Unauthorized`). Ponowne uruchomienie sesji nie psuje niczego. Uwaga: Cassandra 5 blokuje zmianę hasła tej samej roli częściej niż co 5 s, więc hook celowo nie robi `ALTER ROLE`. Admin używa w PoC domyślnego `cassandra`/`cassandra` (do zmiany).

### Neo4j Community

Działa: Bolt z Pythona, odczyt i zapis przez connector Sparka (`6.0.0_for_spark_4`), Neo4j Browser (port 7474). Ograniczenia edycji Community: jedna baza (`CREATE DATABASE` jest niedostępne), a `CREATE USER` działa, ale konta nie mają ról, więc **nie ma izolacji między użytkownikami**. Każdy widzi wszystko. Izolację można zapewnić tylko konwencją (np. etykiety z prefiksem studenta). Haków do Neo4j nie dodano.

### Zamykanie sesji i zasoby

- Wylogowanie zatrzymuje i usuwa kontener studenta (`shutdown_on_logout`). Przetestowane.
- Studenci często zamykają kartę bez wylogowania, więc działa też `idle-culler` (domyślnie 60 min bez aktywności, parametr `USER_IDLE_TIMEOUT`) oraz zabijanie bezczynnych kerneli po 30 min (`KERNEL_IDLE_TIMEOUT`). Kernel trzyma sesję Sparka, a ta w trybie standalone blokuje rdzenie workera, więc to ważniejsze niż samo zatrzymanie kontenera.
- **`spark-defaults.conf` nie działa w kernelu Scala.** Plik czyta `spark-submit`, a PySpark go używa. Almond uruchamia Sparka w swojej JVM i go pomija. Obejście: przy budowie obrazu skrypt przepisuje `spark-defaults.conf` na argumenty `-Dspark.*` w `kernel.json` kernela Scala (Spark czyta właściwości systemowe). Dzięki temu jeden plik rządzi PySparkiem i Scalą. Wyjątek: `spark.driver.memory` (nie działa jako właściwość systemowa, bo JVM już działa).
- Dodatkowe zabezpieczenie na masterze: `SPARK_MASTER_OPTS=-Dspark.deploy.defaultCores=1` (parametr `SPARK_DEFAULT_CORES`) obowiązuje klientów, którzy sami nie ustawią `spark.cores.max`.

### Dynamic allocation (skalowanie executorów do 0)

W `singleuser/spark-defaults.conf`: `minExecutors=0`, `maxExecutors=2`, 1 rdzeń na executor, `executorIdleTimeout=60s`, `shuffleTracking.timeout=120s`, `cachedExecutorIdleTimeout=300s`. Student bez pracy po ok. 1-2 minutach nie zajmuje żadnych rdzeni, a kolejna komórka sama przywraca executor.

Przetestowano (z skróconymi limitami czasu 10 s) w PySparku i w Scali: 0 executorów na starcie, 1 po zadaniu, **0 po bezczynności**, 1 po kolejnym zadaniu. Pierwsze zadanie po przerwie trwa ok. 2,4 s dłużej (start executora).

Ważne: bez ustawienia `shuffleTracking.timeout` executor, który wykonał agregację (shuffle), **nie jest zwalniany** (domyślnie bez limitu), a prawie każde zapytanie studenta ma shuffle. Zwolnienie executora z danymi shuffle lub cache oznacza ich ponowne przeliczenie, jeśli kolejna akcja z nich skorzysta (poprawność zachowana).

### Czego nadal nie ma
- StartTLS/LDAPS (w PoC `tls_strategy=insecure`, bo LDAP jest w sieci Dockera),
- prawdziwego NFS (zamiast niego wolumen Dockera zamontowany pod `/home`),
- konta serwisowego tylko do odczytu (PoC używa admina LDAP do pobrania UID/GID).

## Wersja z NFS (`compose.nfs.yaml`)

Symuluje najtrudniejszy przypadek, czyli filer jak na Taurusie: **NFSv4.2, `sec=sys`, `root_squash`, eksport po adresie IP klienta, opcje montowania `hard`/`local_lock=none`**, a katalogi domowe istnieją wcześniej i należą do UID z LDAP. Serwer to mały obraz Alpine z `nfs-utils` (kernelowy nfsd z maszyny wirtualnej Dockera Desktop, kontener jest `privileged`).

```bash
cd compose
F="-f compose.yaml -f compose.ldap.yaml -f compose.nfs.yaml"
docker compose -f compose.yaml -f compose.ldap.yaml down     # przy pierwszym przełączeniu: zmienia się podsieć spark_net
docker rm -f spark-user-4alice spark-user-4bob 2>/dev/null
docker compose $F up -d nfs      # NFS musi działać, zanim Docker zamontuje wolumen
docker compose $F up -d
```

Montowanie robi demon Dockera przy tworzeniu kontenera (wolumen `type: nfs`), czyli analogicznie do `/etc/fstab` na hoście VM. Dlatego serwer NFS musi wystartować wcześniej, a nie tylko „przed startem" Huba (`depends_on` nie wystarcza, bo wolumen jest montowany przy `create`).

### Przetestowane

| Test | Wynik |
|---|---|
| Montowanie `/home` w Hubie i kontenerach: NFSv4.2, `sec=sys`, `hard`, `local_lock=none` | działa (opcje jak na Taurusie) |
| `root_squash`: Hub (root) nie może tworzyć ani zapisywać w katalogach studentów | potwierdzone (`Permission denied`) |
| Student zapisuje do własnego `/home/stud2024/<login>`, nie zapisze do cudzego (755) | zgodnie z oczekiwaniem; właściciele widoczni jako UID z LDAP |
| PySpark (+UDF), kernel Scala, Cassandra z kontem per student na katalogu domowym na NFS | działa |
| Awaria serwera NFS (`hard`): operacje na `/home` **zawieszają się** | potwierdzone |
| Powrót serwera NFS | I/O wraca po ok. **95 s** (okres karencji NFSv4, 90 s), bez zrywania kontenerów |

### Zmiany w konfiguracji wynikające z NFS

1. **Hub nie może tworzyć ani zmieniać właściciela katalogów domowych** (`root_squash`). Katalogi muszą istnieć wcześniej na filerze. Hook zgłasza czytelny błąd, jeśli katalogu brakuje. Ważne pytanie do administratora: kto i jak tworzy katalogi domowe nowych studentów (np. `pam_mkhomedir` na Taurusie).
2. **Pliki passwd/group dla `libnss-wrapper` nie mogą leżeć w katalogu domowym** (root nie ma tam prawa zapisu). Przeniesione na lokalny wolumen `nss` (`/nss/<login>.passwd`), montowany read-only do kontenerów studentów. Dotyczy też wersji LDAP bez NFS.
3. **Nazwa wolumenu domów jest parametrem** (`HOMES_VOLUME`), a konfiguracja Huba nie zakłada już lokalnego wolumenu.
4. Serwer NFS musi eksportować korzeń NFSv4 (`fsid=0`) z systemu plików innego niż overlayfs. W PoC to `tmpfs` z `/export/home` podpiętym z wolumenu, a klient montuje `:/home`.

### Ograniczenia symulacji
- Docker Desktop (VM z Linuksem): serwer i klient dzielą jądro. Zachowanie przy utracie sieci między osobnymi maszynami może być bardziej dokuczliwe.
- Nie symulujemy kwot, zapełnienia dysku, Kerberosa ani ograniczenia eksportu do pojedynczych adresów hostów (eksport dla całej podsieci `172.28.0.0/24`).

## Dashboard topologii i dodatkowe node'y

Dashboard (`dashboard/`, port 8088) rysuje graf kontenerów sieci `spark_net` (zależności z `depends_on`, notebooki użytkowników, workery zarejestrowane w masterze Sparka). Workery z innych maszyn pojawiają się same, w osobnej ramce node'a (nazwy w `NODE_NAMES`).

Serwer główny (`compose.cluster.yaml` dodaje wejście dla node'ów):

```bash
cd compose
echo "WAN_PATH_SECRET=$(openssl rand -hex 16)" > .env
docker compose -f compose.yaml -f compose.cluster.yaml up -d --build
```

Dołączany node (inna maszyna, wymaga `wan/id_ed25519`, którego klucz publiczny jest w `wan/authorized_keys` na serwerze):

```bash
cp .env.node.example .env.node   # NODE_IP, WAN_URL, WAN_PATH_SECRET
docker compose -p spark-node -f compose.node.yaml --env-file .env.node up -d --build
```

Transport: wss (wstunnel, przez nginx) -> `ssh -w` (tun L3) -> kontener `wan-gw` z proxy-ARP, który wystawia `NODE_IP` w podsieci `10.77.0.0/24`. Dzięki temu driver, executory i master widzą się po zwykłych adresach IP. Sprawdzone: job PySpark z executorami na obu node'ach. Szablony vhostów nginx: `nginx/`.

### Dołączenie większej maszyny jako 4 workery (testy wydajności)

`compose.node.yaml` stawia na dołączanej maszynie 4 procesy workera (`spark-worker`..`spark-worker-4`) za jednym tunelem, każdy po `SPARK_WORKER_CORES`/`SPARK_WORKER_MEMORY` z `.env.node` (patrz komentarz w `.env.node.example` z przykładem dla hosta 24 rdzenie / 128 GB). Jeśli potrzebny tylko jeden worker, usuń serwisy `spark-worker-2/3/4` i ich wolumeny z `compose.node.yaml`.

Włączenie na serwerze głównym (`spark0`):
1. Dopisz `compose.cluster.yaml` do `STACK_FILES` w `.env` i ustaw `WAN_PATH_SECRET` (`openssl rand -hex 16`), jeśli jeszcze nie ustawiony.
2. Odbierz klucz publiczny SSH z dołączanej maszyny i dopisz go do `wan/authorized_keys`.
3. Na czas testu zatrzymaj lokalne workery na `spark0` (`spark-worker`, `spark-worker-2`), żeby nie liczyć zasobów dwa razy w jednym klastrze.
4. Wdróż (`./stack.sh up`), potem na dołączanej maszynie: `cp .env.node.example .env.node` (ustaw `NODE_IP`, `WAN_URL` na adres `spark0`, `WAN_PATH_SECRET`, sizing workerów) i `docker compose -p spark-node -f compose.node.yaml --env-file .env.node up -d --build`.

## HDFS (compose.hdfs.yaml)

Wspólny system plików dla sterowników i executorów Sparka (NameNode + DataNode, replikacja 1, dane w `hdfs-name` i `hdfs-data`).

- Ścieżki względne w Sparku (`spark.read.csv("dane.csv")`, `df.write.parquet("wynik")`, `saveAsTable`) wskazują `/user/<login>`. Użytkownik to `HADOOP_USER_NAME` (ustawiany przy logowaniu), a pliki zapisane przez executory należą do niego.
- Katalogi `/user/<login>` zakłada hub i bramka SSH przy logowaniu (`spark_provision.ensure_hdfs_home`). Katalogi wspólne: `/tmp` (1777), `/warehouse` (1777, katalog Iceberg `ice`), `/shared` (755).
- Narzędzia w notebooku i na bramce SSH: `hdfs dfs -put plik.csv .`, `hdfs dfs -ls`, `hdfs dfs -get ...` oraz moduł `sparkhdfs` (`fs = sparkhdfs.client(); fs.upload("a.csv", "lokalny.csv")`).
- Uwierzytelnianie bez Kerberosa: HDFS wierzy nazwie użytkownika. Superużytkownik ma tajną nazwę `HDFS_ADMIN_USER` (znają ją tylko hub i bramka). Student może podać nazwę innego studenta, więc izolacja jest „z zaufania”; pełna wymagałaby Kerberosa.
- Iceberg na klastrze: katalog `ice` (`hdfs://namenode:8020/warehouse`), np. `CREATE TABLE ice.db.t (id bigint) USING iceberg`.

### Szybkość i przykład użycia
- Polecenie `hdfs dfs` uruchamia za każdym razem JVM klienta Hadoopa. Wrapper używa zawężonego classpath (shaded klient) i szybkich flag JVM, co skraca jedno polecenie z ok. 5 s do ok. 2 s. W Pythonie szybciej jest użyć `sparkhdfs.client()` (WebHDFS, bez JVM, odpowiedź w ułamku sekundy). Sam transfer jest szybki (100 MB w ok. 2 s).
- Przykładowy notebook: `/opt/spark-examples/Spark_HDFS_Cassandra_Neo4j.ipynb` w obrazie. Przy starcie sesji i przy logowaniu SSH trafia do `~/przyklady/`. Ten katalog **zarządzamy my, nie studenci**: pliki z obrazu wracają tam przy każdym starcie sesji i logowaniu, a zmiany studenta w nich nie są zachowywane (kopiujemy tylko pliki, które się różnią, więc daty niezmienionych zostają; cudzych plików nie usuwamy). Dzięki temu zmiana przykładu w repozytorium dociera do wszystkich po wdrożeniu, bez ręcznego sprzątania. Notebook ma na górze ostrzeżenie o tym, z instrukcją skopiowania go do własnego katalogu. Pokazuje start sesji, zapis i odczyt w HDFS, wgranie i pobranie pliku, Cassandrę i Neo4j.

## Monitoring i panele administracyjne (compose.monitoring.yaml)

Prometheus, Grafana (dashboard „Platforma Spark”), node-exporter i cAdvisor w osobnej sieci `spark_admin`, niewidocznej dla sesji studentów. Dostęp tylko przez nginx pod `https://PUBLIC_HOST/admin/` (jedna nazwa hosta, bez osobnej subdomeny), po zalogowaniu kontem LDAP administratora (`HUB_ADMINS` albo grupa `ADMIN_GROUP` na serwerze; bramka `admin-auth`, po 5 błędnych próbach blokada na 5 minut). Logowanie to **formularz** `/admin/login` i sesja trzymana **po stronie serwera** (w pamięci `admin-auth`); w ciasteczku (HttpOnly, Secure, SameSite=Lax) jest tylko losowy identyfikator, ważny `ADMIN_SESSION_TTL` s (domyślnie 8 h). Nie używamy Basic auth, bo z niego przeglądarka nie potrafi się wylogować, a hasło leci z każdym żądaniem. Wylogowanie (`/admin/logout`, tam kieruje też „Sign out” w Grafanie, `GF_AUTH_SIGNOUT_REDIRECT_URL`) usuwa sesję z serwera, więc zapisany wcześniej identyfikator przestaje działać natychmiast. Restart `admin-auth` wylogowuje wszystkich. Usunięcie konta z listy administratorów unieważnia jego sesje od razu. Powrót po zalogowaniu obejmuje tylko ścieżki z `/admin/` (bez parametrów):

- `/admin/grafana/` (logowanie z nagłówka bramki, wszyscy zalogowani administratorzy mają rolę Admin),
- `/admin/prometheus/`, `/admin/spark/` (Spark Master UI przez reverse proxy), `/admin/hdfs/` (interfejs NameNode), `/admin/dashboard/` (topologia).
- Spark (master, workery) i HDFS wystawiają metryki dla Prometheusa; metryki huba (`/hub/metrics`) są niedostępne z zewnątrz.
