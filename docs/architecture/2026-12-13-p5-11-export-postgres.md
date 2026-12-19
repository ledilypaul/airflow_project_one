# P5-11 — Export Postgres du staging

- **Backlog :** fiche P5-11 (`docs/audit/2026-11-23-backlog-phase5.md`).
- **Usage :** `docs/configuration/sources.md`, « Exporter vers Postgres ».

## Choix

- **Quelles lignes.** Pour chaque fichier traité par le run, la partition de sa dernière ligne
  `processed` dans `file_list`. Pas la partition la plus récente du lac : un fichier devenu vide
  n'en a plus, et d'anciennes lignes réapparaîtraient. Rejouer un ancien run exporte donc l'état
  courant.
- **Garde.** Une table de staging absente est une erreur (un `LAKE_ROOT` faux viderait la cible).
- **psycopg 3** par `PostgresHook.get_conn()`, COPY ligne à ligne, une transaction et un verrou
  consultatif par table.
- **`upsert`** passe par une table temporaire et ne recule jamais (`lake_file_id`).

## Vérifié

Tests sur `postgres:17.12` par Docker, et la tâche entière avec de vraies Connections.

## Non fait

Lac objet (s3, gs), export Spark JDBC, sources sans `columns_type` (parquet, xlsx), migration de
table, essai sur Kubernetes. Les lignes d'un export sont chargées en mémoire : volume non mesuré.
