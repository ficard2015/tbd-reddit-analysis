
# Proiect TBD – Analiza postărilor de top de pe Reddit

**Echipa_A:** Alexandru Ficard, Iulia Balint

**Set de date:** [Reddit Top 2.5 Million](https://github.com/umbrae/reddit-top-2.5-million) – primele ~1.000 de postări din toate timpurile pentru fiecare din cele 2.500 de subreddit-uri populare (instantaneu din 2013).

Acest depozit conține implementarea următoarelor obiective:
- **O1 – Colectarea și pregătirea datelor (Data Acquisition).**
- **O2 – Stocarea datelor (Data Storage).**
- **O3 – Analiza datelor (Data Analysis).**
  - **Scenario A – Analiză exploratorie și vizualizare (Hive + Power BI).**
  - **Scenario B – To be done**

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
│   ├── download_dataset.py
│   └── prepare_data.py
├── o2_storage/
│   ├── upload_to_hdfs.sh
│   ├── create_tables.hql
│   └── run_hive.sh
└── o3_analysis/
    └── scenario_a_hive_powerbi/
        ├── queries/
        │   ├── 01_posts_by_hour.hql
        │   ├── 02_posts_by_weekday.hql
        │   ├── 03_posts_by_weekday_hour.hql
        │   ├── 04_content_type_by_year.hql
        │   ├── 05_score_by_content_type.hql
        │   └── 06_subreddit_size_vs_score.hql
        ├── dashboard/                dashboard Power BI
        └── export_results.sh         exportul rezultatelor în CSV

data/
├── raw/                              zona brută (fișierele originale, nemodificate)
├── processed/                        zona curată (Parquet, gata de analiză)
└── analysis/
    └── scenario_a/                   rezultatele interogărilor Hive în format CSV

```

`data/` nu este inclus în depozit; se regenerează cu pașii de mai jos.

## Cerințe

- Python 3.9+
- Docker Desktop cu Docker Compose
- Conexiune la internet
- Microsoft Power BI Desktop (pentru vizualizarea și actualizarea dashboardului din O3 – Scenario A)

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

## Rulare O3
### Scenario A: Analiză exploratorie și vizualizare

Etapele O1 și O2 trebuie finalizate înainte de executarea interogărilor.

1. Pornirea infrastructurii, dacă aceasta este oprită:

   ```powershell
   docker compose up -d namenode datanode hive-metastore-db hive-metastore hive-server2
   ```

2. Verificarea stării serviciilor:

   ```powershell
   docker compose ps
   ```

   Se așteaptă ca HiveServer2 să ajungă în starea `healthy`.

3. Executarea interogărilor HiveQL și exportul rezultatelor:

   ```powershell
   docker compose exec -T hive-server2 bash /opt/project/src/o3_analysis/scenario_a_hive_powerbi/export_results.sh
   ```

   Scriptul execută cele șase interogări și salvează rezultatele în format CSV în directorul `data/analysis/scenario_a/`.

   Directorul de ieșire este accesibil containerului HiveServer2 printr-un bind mount configurat în `docker-compose.yml`.

4. Deschiderea și configurarea dashboardului în Power BI Desktop:

   - se deschide fișierul `.pbix` din directorul `src/o3_analysis/scenario_a_hive_powerbi/dashboard/`;
   - se accesează `Home` → `Transform data` → `Data source settings`;
   - se selectează fiecare sursă CSV și, prin `Change Source...` → `Browse...`, se actualizează calea către fișierul corespunzător din directorul local `data/analysis/scenario_a/`;
   - se selectează `Close` → `Close & Apply`, apoi `Refresh` în Power BI Desktop.

   Actualizarea căilor este necesară la prima utilizare pe un alt calculator.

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

## Ce face pasul O3
### Scenario A

**Obiectiv:** analiza caracteristicilor postărilor de top de pe Reddit și a evoluției acestora în perioada 2006–2013.

### Analiză exploratorie cu Apache Hive

Analiza utilizează tabelele externe `reddit.posts` și `reddit.subreddits`, definite în O2.

| Interogare | Descriere |
|---|---|
| `01_posts_by_hour.hql` | Distribuția postărilor și a scorurilor în funcție de ora publicării și an |
| `02_posts_by_weekday.hql` | Distribuția postărilor și a scorurilor în funcție de ziua săptămânii și an |
| `03_posts_by_weekday_hour.hql` | Analiza combinată a zilei săptămânii și a orei publicării |
| `04_content_type_by_year.hql` | Evoluția distribuției tipurilor de conținut |
| `05_score_by_content_type.hql` | Compararea scorurilor medii și mediane în funcție de tipul conținutului și an |
| `06_subreddit_size_vs_score.hql` | Analiza relației dintre numărul de abonați ai subreddit-urilor și scorurile postărilor |

Scorurile mediane sunt estimate utilizând funcția Hive `PERCENTILE_APPROX`.

Pentru asocierea postărilor cu metadatele subreddit-urilor, numele acestora sunt normalizate prin `LOWER(TRIM(...))`, evitând diferențele de capitalizare și spațiile suplimentare.

**Exportul rezultatelor** (`export_results.sh`):
- execută automat toate interogările HiveQL din directorul `queries/`, utilizând clientul Beeline;
- exportă rezultatele în format CSV, cu antet;
- utilizează fișiere temporare pentru a evita înlocuirea rezultatelor existente în cazul unei execuții eșuate.

### Dashboard Power BI

Dashboardul utilizează rezultatele agregate în Hive și este organizat în patru pagini:

- **Temporal Analysis:** distribuția postărilor în funcție de oră și ziua săptămânii, heatmap și indicatori pentru numărul total de postări și scorul mediu.
- **Temporal Score Analysis:** compararea scorurilor medii și mediane în funcție de ora și ziua publicării.
- **Content Analysis:** evoluția distribuției absolute și procentuale a tipurilor de conținut și compararea scorurilor acestora.
- **Subreddit Analysis:** reprezentarea relației dintre numărul de abonați și scorul mediu al postărilor, utilizând un scatter plot cu axa X logaritmică.

Dashboardul include filtre interactive pentru selectarea anului sau a intervalului de ani.

Pentru calcularea indicatorilor au fost definite trei măsuri DAX:

| Măsură | Descriere |
|---|---|
| `Total Posts` | Numărul total de postări din contextul de filtrare curent |
| `Average Score` | Media ponderată a scorurilor medii, utilizând numărul de postări din fiecare grup |
| `Pearson Correlation` | Coeficientul de corelație Pearson dintre numărul de abonați și scorul mediu al postărilor la nivel de subreddit |

Pentru vizualizările scorurilor mediane agregate în Hive se utilizează selectarea unui singur an, deoarece mediana globală nu poate fi reconstruită prin agregarea medianelor individuale.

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

## Rezultate O3
### Scenario A

### Indicatori generali

| Indicator | Valoare |
|---|---:|
| Postări analizate | 2.266.097 |
| Subreddit-uri analizate | 2.497 |
| Interogări HiveQL | 6 |
| Fișiere CSV generate | 6 |
| Pagini dashboard Power BI | 4 |
| Mediana numărului de abonați | 8.834 |
| Coeficientul de corelație Pearson | 0,698 |

### Observații principale

- În perioada 2009–2013, cele mai multe postări de top din fiecare an au fost publicate în intervalul orar 17:00–17:59 UTC, cu excepția anului 2010, când intervalul de vârf a fost 18:00–18:59 UTC.
- Sâmbăta înregistrează cel mai mic număr de postări în fiecare an din perioada 2008–2013.
- Distribuția tipurilor de conținut evoluează de la predominanța linkurilor în primii ani la predominanța imaginilor începând cu anul 2012.
- Postările de tip imagine înregistrează cele mai mari scoruri medii și mediane în perioada 2009–2013.
- Există o corelație liniară pozitivă între numărul de abonați ai subreddit-urilor și scorul mediu al postărilor acestora (r ≈ 0,698).

### Limitările analizei

- Setul de date conține postări de top, nu totalitatea postărilor publicate pe Reddit.
- Anii 2006 și 2013 sunt acoperiți doar parțial, iar primii ani conțin un număr redus de postări.
- Orele publicării sunt exprimate în UTC.
- Numărul de abonați reprezintă un instantaneu din 2013, nu numărul de abonați la momentul publicării fiecărei postări.
- Scorul mediu ponderat din Power BI este calculat pe baza mediilor rotunjite în Hive, putând exista diferențe minore de precizie.
- Corelația dintre dimensiunea subreddit-urilor și scorurile postărilor nu implică o relație de cauzalitate.

