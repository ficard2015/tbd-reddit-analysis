
# Proiect TBD – Analiza postărilor de top de pe Reddit

**Echipa_A:** Alexandru Ficard, Iulia Balint

**Set de date:** [Reddit Top 2.5 Million](https://github.com/umbrae/reddit-top-2.5-million) – primele ~1.000 de postări din toate timpurile pentru fiecare din cele 2.500 de subreddit-uri populare (instantaneu din 2013).

Acest depozit conține implementarea următoarelor obiective:
- **O1 – Colectarea și pregătirea datelor (Data Acquisition).**
- **O2 – Stocarea datelor (Data Storage).**

## Structura

```
docker-compose.yml                    configurarea infrastructurii Big Data
hadoop.env                            configurarea HDFS
.gitattributes                        configurarea terminatorilor de linie

docker/hive/
├── Dockerfile                        imagine Hive cu driver JDBC PostgreSQL
└── conf/
    └── core-site.xml                 configurarea accesului Hive la HDFS

src/
├── o1_ingestion/
│   ├── download_dataset.py           descărcarea și validarea datelor brute
│   └── prepare_data.py               curățarea și îmbogățirea datelor cu Spark
└── o2_storage/
    ├── upload_to_hdfs.sh             încărcarea datelor procesate în HDFS
    ├── create_tables.hql             crearea tabelelor externe și înregistrarea partițiilor
    └── run_hive.sh                   executarea scripturilor HiveQL

data/
├── raw/                              zona brută (fișierele originale, nemodificate)
└── processed/                        zona curată (Parquet, gata de analiză)
```

`data/` nu este inclus în depozit; se regenerează cu pașii de mai jos.

## Cerințe

- Python 3.9+
- Docker Desktop cu Docker Compose
- Conexiune la internet

## Rulare O1 – Colectarea și pregătirea datelor

1. Descărcarea datelor (≈ 400 MB arhivă, 1,3 GB CSV):

   ```powershell
   python src/o1_ingestion/download_dataset.py
   ```

   Rezultat: `data/raw/csv/<subreddit>.csv` (2.499 fișiere), `data/raw/manifest.json` și `data/raw/_ingestion_log.json` (număr de fișiere, dimensiune, fișiere lipsă).

2. Pregătirea datelor cu Spark:

   ```powershell
   docker compose run --rm --service-ports spark
   ```

   În timpul rulării, interfața Spark este disponibilă la http://localhost:4040.

## Rulare O2 – Stocarea datelor

Etapa O1 trebuie finalizată înainte de încărcarea datelor în HDFS.

1. Pornirea infrastructurii HDFS:

   ```powershell
   docker compose up -d namenode datanode
   ```

   Interfața web HDFS este disponibilă la http://localhost:9870.

2. Încărcarea datelor procesate în HDFS:

   ```powershell
   docker compose exec namenode bash /opt/project/src/o2_storage/upload_to_hdfs.sh
   ```

3. Crearea directoarelor warehouse:

   ```powershell
   docker compose exec namenode hdfs dfs -mkdir -p /warehouse/managed /warehouse/external
   ```

4. Construirea imaginii Hive și pornirea serviciilor:

   ```powershell
   docker compose build hive-metastore
   docker compose up -d hive-metastore-db hive-metastore hive-server2
   ```

5. Verificarea stării serviciilor:

   ```powershell
   docker compose ps
   ```

   Se așteaptă ca PostgreSQL, Hive Metastore și HiveServer2 să ajungă în starea `healthy`.

6. Crearea bazei de date, a tabelelor externe și înregistrarea partițiilor:

   ```powershell
   docker compose exec -T hive-server2 bash /opt/project/src/o2_storage/run_hive.sh /opt/project/src/o2_storage/create_tables.hql
   ```

7. Verificarea datelor stocate:

   ```powershell
   docker compose exec namenode hdfs fsck /reddit
   ```

   ```powershell
   docker compose exec hive-server2 beeline -u "jdbc:hive2://localhost:10000/reddit" -n hive -e "SHOW TABLES; SHOW PARTITIONS posts;"
   ```

   ```powershell
   docker compose exec hive-server2 beeline -u "jdbc:hive2://localhost:10000/reddit" -n hive -e "SELECT COUNT(*) FROM posts; SELECT COUNT(*) FROM subreddits;"
   ```

   Rezultate așteptate: HDFS `HEALTHY`, 2 tabele, 8 partiții anuale, 2.266.097 postări și 2.500 subreddit-uri.

### Oprirea și repornirea infrastructurii

Oprire:

```powershell
docker compose down
```

Repornire:

```powershell
docker compose up -d namenode datanode hive-metastore-db hive-metastore hive-server2
```

Datele HDFS și metadatele Hive sunt păstrate în volume Docker persistente. Nu este necesară reîncărcarea datelor sau recrearea tabelelor. Înainte de executarea interogărilor se așteaptă ca HiveServer2 să ajungă în starea `healthy`.

**Atenție:** `docker compose down -v` șterge volumele Docker, inclusiv datele HDFS și metadatele Hive.

## Ce face pasul O1

**Colectare** (`download_dataset.py`): descarcă arhiva de pe GitHub, extrage doar fișierele CSV și `manifest.json` și verifică dacă fiecare subreddit din manifest are un fișier CSV. Subreddit-ul `AmISexy` apare în manifest, dar fișierul lipsește din sursa originală; acest lucru este înregistrat în jurnalul de ingestie.

**Curățare** (`prepare_data.py`):
- toate coloanele sunt citite ca text și convertite explicit la tipul corect;
- modul ANSI (Spark) este dezactivat explicit (`spark.sql.ansi.enabled=false`), astfel încât conversiile numerice invalide să producă valori `NULL` în loc să oprească procesarea;
- CSV-urile sunt citite cu `multiLine`, deoarece textul postărilor (`selftext`) conține linii noi;
- rândurile fără `id`, dată, scor sau valoare `is_self` validă sunt mutate în `data/processed/rejected/` (pentru audit);
- postările duplicate (același `id`) sunt eliminate, păstrându-se varianta cu scorul cel mai mare;
- șirurile goale din câmpurile text prelucrate devin `NULL`, iar `"True"`/`"False"` devin valori booleene;
- coloana `edited` (care conține fie `True`/`False`, fie un timestamp) este împărțită în `is_edited` și `edited_utc`;
- coloanele redundante `name` (= `t3_` + id) și `thumbnail` sunt eliminate;
- numele subreddit-ului este preluat din numele fișierului.

**Îmbogățire** (coloane derivate pentru analizele următoare): `created_ts`, `year`, `month`, `day_of_week`, `hour_utc`, `title_len`, `title_words`, `title_is_question`, `selftext_len`, `upvote_ratio`, `content_type` (self / image / video / link) și `subreddit_subscribers` (din manifest).

## Ce face pasul O2

**Stocare în HDFS:** datele procesate în O1 sunt stocate în Hadoop Distributed File System (Apache Hadoop 3.4.1), păstrând formatul Parquet și partiționarea anuală a postărilor. Infrastructura locală utilizează un NameNode și un DataNode, cu factor de replicare 1.

**Încărcarea datelor** (`upload_to_hdfs.sh`):
- verifică existența și finalizarea seturilor de date generate în O1;
- așteaptă ieșirea HDFS din safe mode;
- încarcă datele într-un director temporar, redenumit după finalizarea transferului;
- evită reîncărcarea seturilor de date deja existente și marcate ca finalizate;
- detectează directoarele rămase în urma unor încărcări incomplete;
- afișează dimensiunile seturilor de date și verifică integritatea HDFS.

**Integrarea cu Apache Hive 4.2.1:**
- Hive Metastore gestionează metadatele bazei de date, ale tabelelor și ale partițiilor;
- PostgreSQL 17.2 asigură stocarea persistentă a metadatelor Hive;
- HiveServer2 permite executarea interogărilor HiveQL prin clientul Beeline;
- interogările sunt executate utilizând Apache Tez în mod local, fără un cluster YARN separat.

**Definirea tabelelor** (`create_tables.hql`): creează baza de date `reddit` și două tabele externe care referă direct fișierele Parquet existente în HDFS. Partițiile anuale ale tabelului `posts` sunt înregistrate în Hive Metastore prin `MSCK REPAIR TABLE`.

**Automatizare și persistență:** infrastructura este configurată prin Docker Compose, iar scriptul `run_hive.sh` permite executarea neinteractivă a fișierelor HiveQL. Serviciile PostgreSQL, Hive Metastore și HiveServer2 au healthcheck-uri pentru verificarea disponibilității conexiunilor. Datele HDFS și metadatele Hive sunt păstrate în volume Docker persistente.

## Rezultate O1

| Ieșire | Conținut |
|---|---|
| `data/processed/posts/` | postările curate, Parquet partiționat pe `year` |
| `data/processed/subreddits/` | un rând per subreddit: abonați, descriere, rang |
| `data/processed/rejected/` | rândurile respinse la validare |
| `data/processed/_quality_report.json` | raport de calitate |

Procesarea a fost testată în mai multe rulări, cu durate de aproximativ 3–11 minute, în funcție de resursele disponibile. Indicatorii de calitate verificați au rămas identici.

Rezumatul raportului de calitate:

| Indicator | Valoare |
|---|---|
| Rânduri brute citite | 2.266.098 |
| Rânduri respinse | 1 (rând trunchiat în `Delightfullychubby.csv`) |
| Duplicate eliminate | 0 |
| **Postări finale** | **2.266.097** |
| Subreddit-uri în manifest | 2.500 |
| Subreddit-uri cu postări | 2.497 |
| Subreddit-uri fără postări | `AmISexy`, `GiffingTool`, `promos` |
| Interval de timp | 12.04.2006 – 20.08.2013 |
| Tip conținut | imagine 896.649 · text 639.850 · link 533.025 · video 196.573 |
| Dimensiune Parquet | ≈ 730 MB |
| Număr de atribute finale | 32 |

Numărul de rânduri brute a fost verificat independent cu modulul `csv` din Python și coincide cu cel din Spark. Valorile `NULL` rămase apar în câmpuri opționale și în atributul derivat `upvote_ratio`, pentru care au fost identificate 89 de valori `NULL`.

## Rezultate O2

### Date stocate în HDFS și tabele Hive

| Tabel Hive | Locație HDFS | Înregistrări | Partiționare |
|---|---|---:|---|
| `reddit.posts` | `/reddit/posts/` | 2.266.097 | `year` (2006–2013) |
| `reddit.subreddits` | `/reddit/subreddits/` | 2.500 | Fără partiționare |

Ambele tabele sunt externe și utilizează formatul Parquet.

### Indicatori HDFS

| Indicator | Valoare |
|---|---|
| Dimensiune totală date | 760.635.901 bytes (≈ 725,4 MiB) |
| Fișiere Parquet | 9 |
| Blocuri HDFS | 13 |
| Dimensiune bloc | 128 MiB |
| DataNode-uri active | 1 |
| Factor de replicare | 1 |
| Blocuri lipsă sau corupte | 0 |
| Stare HDFS (`fsck`) | HEALTHY |

### Validarea datelor prin Hive

Numărul total de postări și numărul de postări pentru fiecare an, obținute prin interogări HiveQL, coincid cu rezultatele raportului de calitate generat în O1.

| An | Număr de postări |
|---|---:|
| 2006 | 63 |
| 2007 | 135 |
| 2008 | 4.665 |
| 2009 | 16.764 |
| 2010 | 41.983 |
| 2011 | 207.266 |
| 2012 | 869.846 |
| 2013 | 1.125.375 |
| **Total** | **2.266.097** |

Au fost verificate:
- integritatea fișierelor stocate în HDFS;
- încărcarea inițială și executarea repetată a scriptului de încărcare;
- detectarea unui director temporar care simulează o încărcare incompletă;
- accesul la date prin HiveQL și utilizarea partițiilor anuale;
- persistența datelor HDFS și a metadatelor Hive după oprirea și recrearea containerelor.

Infrastructura este destinată unui mediu local de dezvoltare și testare. Configurația cu un singur DataNode și factor de replicare 1 nu oferă redundanță în cazul pierderii nodului de stocare.
