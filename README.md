# Proiect TBD – Analiza postărilor de top de pe Reddit

**Echipa_A:** Alexandru Ficard, Iulia Balint

**Set de date:** [Reddit Top 2.5 Million](https://github.com/umbrae/reddit-top-2.5-million) – primele ~1.000 de postări din toate timpurile pentru fiecare din cele 2.500 de subreddit-uri populare (instantaneu din 2013).

Acest depozit conține livrabilul intermediar: **O1 – colectarea și pregătirea datelor**.

## Structura

```
docker-compose.yml                    mediu Spark local (Apache Spark 3.5.3, Python 3)
src/o1_ingestion/download_dataset.py  descărcare + validare date brute
src/o1_ingestion/prepare_data.py      curățare și îmbogățire cu Spark -> Parquet
data/raw/                             zona brută (fișierele originale, nemodificate)
data/processed/                       zona curată (Parquet, gata de analiză)
```

`data/` nu este inclus în depozit; se regenerează cu pașii de mai jos.

## Rulare

Cerințe: Python 3.9+ și Docker Desktop.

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

## Ce face pasul O1

**Colectare** (`download_dataset.py`): descarcă arhiva de pe GitHub, extrage doar fișierele CSV și `manifest.json` și verifică dacă fiecare subreddit din manifest are un fișier CSV. Subreddit-ul `AmISexy` apare în manifest, dar fișierul lipsește din sursa originală; acest lucru este înregistrat în jurnalul de ingestie.

**Curățare** (`prepare_data.py`):
- toate coloanele sunt citite ca text și convertite explicit la tipul corect; o conversie eșuată devine `NULL` în loc să oprească procesarea;
- modul ANSI (Spark) a fost dezactivat explicit (spark.sql.ansi.enabled=false), astfel încât conversiile numerice invalide să producă valori NULL inclusiv în versiunile Spark în care modul ANSI este activat implicit;
- CSV-urile sunt citite cu `multiLine`, deoarece textul postărilor (`selftext`) conține linii noi;
- rândurile fără `id`, dată sau scor valid sunt mutate în `data/processed/rejected/` (pentru audit);
- postările duplicate (același `id`) sunt eliminate, păstrându-se varianta cu scorul cel mai mare;
- șirurile goale devin `NULL`, iar `"True"`/`"False"` devin valori booleene;
- coloana `edited` (care conține fie `True`/`False`, fie un timestamp) este împărțită în `is_edited` și `edited_utc`;
- coloanele redundante `name` (= `t3_` + id) și `thumbnail` sunt eliminate;
- numele subreddit-ului este preluat din numele fișierului.

**Îmbogățire** (coloane derivate pentru analizele următoare): `created_ts`, `year`, `month`, `day_of_week`, `hour_utc`, `title_len`, `title_words`, `title_is_question`, `selftext_len`, `upvote_ratio`, `content_type` (self / image / video / link) și `subreddit_subscribers` (din manifest).

## Rezultate

| Ieșire | Conținut |
|---|---|
| `data/processed/posts/` | postările curate, Parquet partiționat pe `year` |
| `data/processed/subreddits/` | un rând per subreddit: abonați, descriere, rang |
| `data/processed/rejected/` | rândurile respinse la validare |
| `data/processed/_quality_report.json` | raport de calitate (vezi mai jos) |

 Procesarea a fost testată în mai multe rulări, cu durate de aproximativ 3–8 minute, în funcție de resursele disponibile. Indicatorii de calitate verificați au rămas identici.

 Rezumatul raportului de calitate (19.12.2026):

| Indicator | Valoare |
|---|---|
| Rânduri brute citite | 2.266.098 |
| Rânduri respinse | 1 (rând trunchiat în `Delightfullychubby.csv`) |
| Duplicate eliminate | 0 |
| **Postări finale** | **2.266.097** |
| Subreddit-uri cu postări | 2.497 (fără postări: `AmISexy`, `GiffingTool`, `promos`) |
| Interval de timp | 12.04.2006 – 20.08.2013 |
| Tip conținut | imagine 896.649 · text 639.850 · link 533.025 · video 196.573 |
| Dimensiune Parquet | ≈ 730 MB |
| Număr de atribute finale | 32 |

Numărul de rânduri a fost verificat independent cu modulul `csv` din Python și coincide cu cel din Spark. Valorile `NULL` rămase apar doar în câmpuri opționale pe Reddit (text, flair, dată de editare). Atributul `upvote_ratio` este `NULL` pentru 89 de postări care nu au niciun vot.
