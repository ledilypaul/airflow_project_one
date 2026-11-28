# P5-8 (3/3) — Ressources par source, moteur par défaut Polars

- **Date :** 2026-11-28
- **Branche :** `feat/p5-8c-k8s-default-polars` (depuis `develop`)
- **Backlog :** fiche P5-8 ; étapes 1 et 2 : `2026-11-28-p5-8a-polars-task.md`,
  `2026-11-28-p5-8b-spark-optional.md`

## Ce qui change

- **`PIPELINE_DEFAULT_ENGINE` vaut `polars` par défaut.** Une source sans `source.engine` est lue
  par Polars.
- **Replis `config/defaults/`** : configs Polars, `engine: polars` déclaré, donc valides quel que
  soit le défaut ; `ingest__unmatched` prend le moteur des replis. Le xlsx garde « tout en texte »
  (`infer_schema_length: 0`, l'équivalent de `dtype: str`).
- **Sources d'exemple** : `imdb` et `orders` déclarent `engine: spark` ; nouvelle source
  `orders_polars` (Polars, même table `orders`, son fichier `polars_orders_sample.csv`), qui montre
  les deux moteurs dans une même table.
- **Section `execution: {memory, cpu}`** (moteur polars seulement) : `pod_override` du conteneur
  `base` de `polars_read_files` ; mémoire demandée et plafonnée, CPU demandé seulement. Ignorée
  par un autre exécuteur, refusée pour une source Spark.
- **Pods worker sur Kubernetes** : les `DB_*` de `file_list` (mot de passe par `secretKeyRef`).
- Un `PIPELINE_DEFAULT_ENGINE` inconnu reste une erreur d'import de la fabrique : `build_dags`
  appelle `default_engine()` d'abord (avant, `ingest__unmatched` le faisait sans le vouloir).
- Suite de tests : `PIPELINE_DEFAULT_ENGINE=spark` dans `tests/conftest.py`, le moteur pour
  lequel ses configs en ligne sont écrites ; les tests du défaut retirent la variable.

## Run kind (2026-11-28, image `p5-8`)

1. Premier essai : `polars_read_files` échoue, code 1, `One or more required environment
   variables are not set` : le pod worker n'avait pas les `DB_*` (le driver Spark les tient du
   `spark-defaults.conf`, le job Polars tourne dans le pod worker). Corrigé dans
   `deploy/k8s/values-airflow.yaml`, avec un test.
2. Après correction : `ingest__orders_polars` vert, pod worker avec
   `requests {memory: 1Gi, cpu: 1}`, `limits {memory: 1Gi}` ; `lake_staging__orders_polars` émis ;
   `transform_dag` vert ; `stg_orders__current` contient les 5 commandes Spark et les 3 Polars,
   types du contrat ; `ingest__orders` (Spark, mode cluster) vert sur la même image.

## Non vérifié

- `make demo` en local avec les trois sources d'exemple.
- Une variante d'image sans JRE pour un déploiement 100 % Polars (notée en suite dans la fiche).
