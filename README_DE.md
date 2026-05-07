# Tag 17 Lab — Performance Tuning: Partitionen, Caching und kleine Dateien

> :gb: [English Version](README.md)

**Zeitbudget: 1 Stunde.** Zwei Implementierungsaufgaben plus eine schriftliche Syntheseaufgabe.

## Ziel

Diagnostizieren Sie zwei der drei Lakehouse-Performance-Pathologien aus der Vorlesung: das Small-Files-Problem und stillschweigend kaputtes Partition Pruning. Die dritte (Caching) ist Vorlesungsstoff, kein Stub.

Sie werden keine Test-Suite ausführen, um Ihre Arbeit zu verifizieren. Sie werden die **Pipeline ausführen und die Ausgabe lesen** — Dateianzahl fällt nach `OPTIMIZE`, und eine leere `PartitionFilters: []`-Zeile, wo eine nicht-leere stehen sollte. Der ganze Sinn dieses Labs ist es, die Pathologie mit eigenen Augen zu sehen; ein grünes Häkchen ist kein Ersatz dafür.

## Lernziele

Am Ende dieses Labs können Sie (**Bloom-Stufe: Anwenden -> Analysieren**):

1. **Aufbauen** einer einzigen Diagnose, die Dateianzahl, Zeilenanzahl und Lesezeit zu einem nutzbaren Signal kombiniert
2. **Unterscheiden** funktionierendes Partition Pruning von stillschweigend kaputtem Pruning durch Lesen des ausgeführten Plans
3. **Bewerten** der Wahl einer Partitionsspalte und Erklärung, warum hohe Kardinalität das Small-Files-Problem multipliziert

## Bereitgestellt

- `spark_config.py` — Delta-fähige SparkSession-Factory (vollständig, nicht ändern)
- `pipeline.py` — `_count_parquet_files`, `_count_parquet_files_recursive`, `count_active_files`, `seed_small_files_table`, `seed_partitioned_table`, `seed_orders_table` sind bereitgestellt. Zwei Funktionen sind Stubs: `profile_table` und `pruning_report`.
- `pipeline.py::run_all` — verdrahtet die beiden Stubs zu einem End-to-End-Lauf, der eine Vorher/Nachher-Ansicht jedes Problems ausgibt. Das ist die Visualisierung, auf die Sie hinarbeiten.

> **Datenvolumen.** Die Standardwerte der Seed-Funktionen entsprechen der realistischen Produktions-Pathologie: `seed_small_files_table` erzeugt **100.000 Zeilen verteilt auf 1.000 Parquet-Dateien** (~100 Zeilen pro Datei); `seed_partitioned_table` erzeugt **100.000 Zeilen verteilt auf 5 `order_date`-Partitionen**. Beide werden in Sekunden geseeded.
>
> **Realistische Daten via Faker.** `seed_orders_table` (verwendet von der Syntheseaufgabe) erzeugt 100.000 Bestellungen verteilt auf 500 von Faker generierte Kundennamen und 10 Produktkategorien, über eine kleine Driver-seitige Lookup-Tabelle, die per Broadcast-Join mit `spark.range` verbunden wird — so bleibt die eigentliche Zeilenerzeugung verteilt. Verwenden Sie sie, wenn Sie realistische Strings in `df.show()` möchten; die beiden anderen Seeds verwenden synthetische Ints/Floats, weil Aufgabe 1 und 2 nicht auf Datenrealismus angewiesen sind.

## Setup

```bash
cd standalone
uv sync --dev
uv run python -m standalone   # bricht mit NotImplementedError ab -- so soll es zu Beginn sein
```

Nach jeder fertigen Aufgabe `uv run python -m standalone` erneut ausführen und die Ausgabe lesen. Das ist die Verifikationsschleife.

---

## Aufgabe 1 — `profile_table` (~15 Min.)

Implementieren Sie `profile_table(spark, path)`, das ein Dict mit **allen vier** Schlüsseln zurückgibt:

| Schlüssel | Typ | Bedeutung |
|---|---|---|
| `file_count` | int | *aktive* Parquet-Dateien (aus dem Delta-Log) |
| `row_count` | int | Zeilen in der Tabelle |
| `avg_rows_per_file` | float | `row_count / file_count`, oder `0.0` wenn `file_count == 0` |
| `read_time_s` | float | Wanduhr-Sekunden für ein `read+count` |

Die Vorlesung zeigte `count_parquet_files` und Timing als getrennte Belange. In der Praxis hat man weder isoliert: `file_count` allein sagt nichts aus, `avg_rows_per_file` ist das eigentliche Small-Files-Signal, und `read_time_s` belegt die Auswirkung. Ihre Aufgabe ist es, beides zu einer Diagnose zusammenzuführen, die Sie tatsächlich zweimal ausführen würden — einmal vor, einmal nach `OPTIMIZE`.

> **Verwenden Sie `count_active_files`, NICHT `_count_parquet_files_recursive`.** Aktive Dateien stammen aus dem Delta-Log; die On-Disk-Anzahl sinkt nach OPTIMIZE NICHT, weil die alten Dateien bis zum nächsten VACUUM erhalten bleiben. Den falschen Helfer zu verwenden, verbirgt ein funktionierendes OPTIMIZE im Produktions-Monitoring — und führt dazu, dass jemand OPTIMIZE dreimal ausführt, bevor er merkt, dass es schon beim ersten Mal funktioniert hat.

### Verifikation (ausführen, nicht testen)

```bash
uv run python -m standalone
```

Suchen Sie den Block **Small-files problem**. Sie sollten ungefähr Folgendes sehen:

```
Before OPTIMIZE: {'file_count': 1000, 'row_count': 100000, 'avg_rows_per_file': 100.0, 'read_time_s': 2.3...}
After  OPTIMIZE: {'file_count': 1,    'row_count': 100000, 'avg_rows_per_file': 100000.0, 'read_time_s': 0.4...}
-> file_count 1000 -> 1, avg_rows_per_file 100.0 -> 100000.0
```

Worauf Sie achten:
- `file_count` muss drastisch sinken (1000 → einstellige Zahl). Bleibt er bei 1000, zählen Sie On-Disk-Dateien — Helfer-Wahl korrigieren.
- `row_count` muss unverändert bleiben. OPTIMIZE schreibt Dateien um, niemals Zeilen.
- `avg_rows_per_file` muss um ~3 Größenordnungen steigen. Das ist das eigentliche Small-Files-Signal.
- `read_time_s` sollte fallen (die Höhe variiert; die Richtung ist das Signal).

---

## Aufgabe 2 — `pruning_report` (~15 Min.)

Implementieren Sie `pruning_report(spark, path)`, das Pruning **funktionierend und scheiternd auf derselben partitionierten Tabelle** zeigt.

Die Tabelle bei `path` ist nach `order_date` partitioniert. Führen Sie zwei Filter aus und erfassen Sie jeweils den ausgeführten Plan via `df._jdf.queryExecution().executedPlan().toString()`:

1. Gleichheit auf Partitionsspalte: `df.filter(df.order_date == '2026-01-03')`
2. Gleichheit auf Nicht-Partitionsspalte: `df.filter(df.customer_id == 3)`

**Erkennung — bitte sorgfältig lesen.** Die naive Prüfung `"PartitionFilters: [" in plan` ist **falsch**: `"PartitionFilters: ["` ist ein Teilstring von `"PartitionFilters: []"`, weil `[` derselbe Buchstabe ist. Verwenden Sie eine Regex, die nicht-leeren Klammerinhalt verlangt:

```python
import re
PARTITION_FILTERS_NONEMPTY = re.compile(r"PartitionFilters: \[[^\]]+\]")
is_pruning = PARTITION_FILTERS_NONEMPTY.search(plan) is not None
```

Rückgabe:

| Schlüssel | Typ | Bedeutung |
|---|---|---|
| `partition_plan` | str | Ausgeführter Plan für den Partitionsspalten-Filter |
| `partition_pruning` | bool | True genau dann, wenn nicht-leere `PartitionFilters` in `partition_plan` |
| `other_plan` | str | Ausgeführter Plan für den `customer_id`-Filter |
| `other_pruning` | bool | True genau dann, wenn nicht-leere `PartitionFilters` in `other_plan` |

Die Vorlesung hat nur den Erfolgsfall demonstriert. Diese Aufgabe reproduziert den häufigsten stillschweigenden Fehlermodus in der Produktion: die Tabelle ist korrekt partitioniert und die Abfrage syntaktisch in Ordnung, aber die Filterspalte ist nicht die Partitionsspalte — also wird jedes Verzeichnis gescannt.

> **Warum nicht `year(order_date)`?** Ältere Dokumente warnen, dass das Umhüllen der Partitionsspalte mit einer Funktion Pruning verhindert. Modernes Spark/Delta ist schlauer — es schiebt diese Funktionen korrekt in `PartitionFilters`. Der zuverlässig kaputte Fall in aktuellem Spark ist das Filtern auf einer Nicht-Partitionsspalte.

### Verifikation (ausführen, nicht testen)

Pipeline erneut ausführen:

```bash
uv run python -m standalone
```

Suchen Sie den Block **Partition pruning**. Sie sollten ungefähr Folgendes sehen:

```
Filter on order_date (partition column):
  PartitionFilters: [isnotnull(order_date#42), (order_date#42 = 2026-01-03)]
  pruning active: True
Filter on customer_id (NOT a partition column):
  PartitionFilters: []
  pruning active: False  <- silent failure
```

Worauf Sie achten:
- Die erste `PartitionFilters`-Zeile enthält eine nicht-leere Liste. Spark liest nur ein Partitionsverzeichnis.
- Die zweite `PartitionFilters`-Zeile ist die leere Liste `[]`. Spark scannt **jedes** Partitionsverzeichnis, obwohl die Abfrage in Ordnung aussieht. Das ist der stille Fehler.
- Wenn `partition_pruning` False oder `other_pruning` True ist, ist Ihre Erkennungslogik falsch — Regex-Hinweis oben erneut lesen.

---

## :brain: Syntheseaufgabe — Die falsche Partitionsspalte diagnostizieren (~30 Min.)

> Kombiniert **Partitionierung + Lesen ausgeführter Pläne + Zählen von Parquet-Dateien** zu einer Diagnose, die die Vorlesung nicht direkt demonstriert. Dies ist die Syntheseaufgabe, die von den Lab-Konventionen des Moduls verlangt wird.

### Szenario

Sie übernehmen eine Bestell-Pipeline. Das Team hat 500 unterschiedliche Kunden und 10 Produktkategorien. Ein neuer Junior-Ingenieur schlägt vor, die Bestelltabelle nach `customer_id` zu partitionieren, "damit die Daten jedes Kunden in einem eigenen Ordner liegen und Abfragen schneller werden". Sie vermuten, dass dies die Performance *verschlechtert*, obwohl Pruning technisch aktiv ist. **Beweisen Sie es.**

### Was zu tun ist

Schreiben Sie ein Skript `synthesis.py` (irgendwo unter `standalone/`), das:

1. Verwendet den bereitgestellten Helfer `seed_orders_table(spark, path, partition_by=...)` (Faker-basiert, 100.000 Zeilen verteilt auf 500 Kundennamen und 10 Kategorien), um denselben Datensatz zweimal zu schreiben:
   - `orders_by_customer/` — `partition_by="customer_id"` (hohe Kardinalität)
   - `orders_by_category/` — `partition_by="category"` (niedrige Kardinalität)
2. Für jede Tabelle Ihre `profile_table` aufruft und einen Filter auf der Partitionsspalte ausführt. Plan erfassen und bestätigen, dass eine nicht-leere `PartitionFilters: [...]`-Liste in *beiden* vorhanden ist (Pruning funktioniert in beiden Fällen — das ist nicht das Problem).
3. **Druckt** eine Vergleichstabelle mit diesen vier Zahlen pro Layout:
   - Gesamte Parquet-Dateianzahl
   - Durchschnittliche Zeilen pro Parquet-Datei
   - Ob `PartitionFilters: [...]` im Plan nicht-leer ist
   - Lesezeit
4. In einem 2–3-Satz-Docstring oben in `synthesis.py` erklärt, **warum** Partitionierung nach `customer_id` die Performance verschlechtert, obwohl Pruning aktiv ist. Verweisen Sie auf den Datei-Overhead pro Verzeichnis.

Führen Sie es so aus, wie Sie die Hauptpipeline ausgeführt haben:

```bash
uv run python -m standalone.synthesis    # oder wie auch immer Sie es verdrahten
```

Sie suchen eine gedruckte Tabelle, in der die kunden-partitionierte Zeile ~10× die Dateianzahl und eine deutlich höhere Lesezeit aufweist.

### Akzeptanzkriterien (selbst überprüft anhand Ihrer gedruckten Ausgabe)

- Die nach Kunde partitionierte Tabelle hat mindestens 10× mehr Parquet-Dateien als die nach Kategorie partitionierte Tabelle für dieselben 100.000 Zeilen.
- Beide Pläne enthalten eine nicht-leere `PartitionFilters: [...]`-Liste — Pruning ist *nicht* das Problem, Datei-Fragmentierung ist es.
- Die Schlussfolgerung identifiziert korrekt hochkardinale Partitionierung als Small-Files-Multiplikator und empfiehlt entweder eine niedrigkardinale Partitionsspalte oder keine Partitionierung + `ZORDER` auf `customer_id`.

---

## Pipeline ausführen

```bash
uv run python -m standalone
```

Das ist die Verifikationsschleife. Lesen Sie die gedruckte Ausgabe: Dateianzahl vor/nach `OPTIMIZE` für Aufgabe 1 und die beiden `PartitionFilters`-Zeilen für Aufgabe 2.

> Eine vorgefertigte Test-Suite gibt es unter `tests/test_performance.py`, falls Sie eine Plausibilitätsprüfung wünschen (`uv run pytest tests/ -v`), aber sie ist nicht der Sinn dieses Labs. Der Sinn ist, die Diagnose-Ausgabe so zu lesen, wie Sie es in der Produktion tun würden. Ein Test, der sagt "PartitionFilters ist leer", ist kein Ersatz dafür, das leere `[]` im Plan tatsächlich *zu sehen* und als stillen Fehlermodus zu erkennen.

## Hinweise

- Verwenden Sie für Aufgabe 1 `count_active_files(spark, path)` — nicht die On-Disk-Variante.
- Verwenden Sie für Aufgabe 2 eine Regex (keine `in`-Teilstring-Prüfung), um leere von nicht-leeren `PartitionFilters`-Listen zu unterscheiden.
- Der ausgeführte Plan ist ein gewöhnlicher Python-String (`._jdf.queryExecution().executedPlan().toString()`); einmal ausdrucken und Sie sehen die Struktur.
- Die bereitgestellten `seed_*`-Funktionen sind bewusst vollständig. Wenn sich eine Aufgabe so anfühlt, als würden Sie deren Setup duplizieren, dann tun Sie das auch — rufen Sie sie stattdessen auf.
