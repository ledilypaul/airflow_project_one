# Phase 1 — Fiabiliser l'ingestion : spécifications fonctionnelles et techniques

Dec 5, 2026 · @Dale

## Vue d'ensemble

La phase 1 compte cinq évolutions, à livrer dans l'ordre du tableau en deux versions : 1.1.0 pour la sécurité, les alertes et la dérive de schéma, puis 1.2.0 pour la quarantaine et l'onboarding. Deux d'entre elles ont déjà une fiche dans le backlog (P5-9, P5-5), une reprend une entrée existante (P3-3), et deux sont nouvelles (P5-13, P5-14). Toutes sont dans le backlog depuis la PR #80.

| Ordre | ID | Évolution | Effort | Dépend de | Version |
| --- | --- | --- | --- | --- | --- |
| 1 | P5-14 | Image signée et scannée | S | — | 1.1.0 |
| 2 | P3-3a | Notifications des alertes | S | — | 1.1.0 |
| 3 | P5-9 | Dérive de schéma | M | — | 1.1.0 |
| 4 | P5-13 | Quarantaine des lignes non conformes | M | P5-9 | 1.2.0 |
| 5 | P5-5 | Onboarding depuis un fichier exemple | M | P5-9 | 1.2.0 |

Les deux premières sont indépendantes et courtes : elles sécurisent ce qui est déjà publié. P5-9 change le chemin de lecture des deux moteurs. La quarantaine s'appuie sur ce même chemin, et l'onboarding écrit la politique de dérive dans le YAML qu'il génère.

### Règles communes

Ces règles viennent du backlog de la phase 5 et s'appliquent à chaque évolution.

- **Une branche `feat/` et une note de conception** dans `docs/architecture/`, au format des notes existantes : pourquoi, faits vérifiés, ce qui n'a pas été vérifié.
- **Aucune régression.** La suite complète reste verte, y compris le run e2e `dag.test()`, et kind quand le chart est touché.
- **Parité des moteurs.** Polars et Spark produisent le même lake, les mêmes résultats qualité et le même code de sortie. Le test doré est étendu à chaque nouveau comportement.
- **Codes de sortie modifiés par ajout seulement.** P5-9 ajoute le 7.
- **Idempotence inchangée.** Une relance réécrit exactement les partitions `(lake_run_id, lake_source_file)` du fichier, et rien d'autre.
- **Documentation à jour** : pages Sphinx concernées, `CLAUDE.md`, `CHANGELOG.md` (section `Unreleased`). Les tests `test_docs_setup.py` restent verts.
- **Tests nommés d'après l'ID** de l'évolution, par exemple `test_p5_9_*.py`.

### Gabarit de chaque spécification

- **Fonctionnelle** : le besoin, le comportement attendu, ce qui est hors périmètre, les critères d'acceptation.
- **Technique** : la conception, les fichiers touchés, les tests, la documentation, et les points à vérifier avant de coder (marqués ❓, comme dans le backlog).

## 1. Image signée et scannée (P5-14)

### Spécification fonctionnelle

**Besoin.** Chaque version publie l'image du projet sur GHCR, mais cette image n'est ni scannée ni signée. Un utilisateur ne peut vérifier ni qu'elle a été construite par ce dépôt, ni ce qu'elle contient, ni ses vulnérabilités connues.

**Comportement attendu.** À chaque tag `vX.Y.Z`, en plus de l'image :

- un **rapport de vulnérabilités** (HIGH et CRITICAL corrigeables) apparaît dans le log du workflow ;
- un **SBOM** au format CycloneDX liste les composants de l'image. Il est joint à la release et attesté ;
- une **attestation de provenance signée** relie l'image au commit et au workflow qui l'ont produite (SLSA Build niveau 2, via Sigstore) ;
- les notes de release donnent la commande de vérification :

```bash
gh attestation verify oci://ghcr.io/ledilypaul/airflow_project_one:X.Y.Z --owner ledilypaul
```

**Hors périmètre.** SLSA niveau 3 (workflow réutilisable isolé), signature cosign séparée, construction de l'image à chaque PR, réduction de la taille de l'image.

**Critères d'acceptation.**

1. Une relance manuelle du workflow de release produit une attestation visible dans l'onglet *Attestations* du dépôt.
2. `gh attestation verify` réussit sur l'image publiée et échoue sur une autre image.
3. Le SBOM est joint à la release.
4. Le rapport Trivy est dans le log, avec un avertissement par vulnérabilité trouvée.
5. Selon la décision D1, une vulnérabilité corrigeable non traitée bloque la publication, ou seulement l'annonce.

### Spécification technique

**Conception**, dans le job `image` de `.github/workflows/release.yml` :

1. `make image`, comme aujourd'hui.
2. Scan de l'image locale **avant le push**, par l'image officielle de Trivy épinglée par digest, la même que le job `trivy-images` de `ci.yml` (pas de `trivy-action`, compromise en mars 2026). Options : `--severity HIGH,CRITICAL --ignore-unfixed`, `.trivyignore` lu, code de sortie selon D1.
3. SBOM par le même Trivy (`--format cyclonedx`), sans nouvel outil.
4. Push, puis lecture du digest (`docker inspect`, `RepoDigests`).
5. Attestation de provenance (`actions/attest-build-provenance`, `push-to-registry: true`) et attestation du SBOM, sur le nom `ghcr.io/<owner>/<repo>` et le digest.
6. Le SBOM passe au job `github-release` comme artefact du workflow et rejoint les fichiers de la release.

**Fichiers touchés.**

- `.github/workflows/release.yml` : le job `image` obtient `id-token: write` et `attestations: write` en plus de `packages: write`.
- `scripts/release_notes.py` : la section image ajoute la commande `gh attestation verify`.
- `tests/unit/test_p3_4_supply_chain.py` : liste blanche des permissions, pin Trivy identique entre `ci.yml` et `release.yml`.
- `tests/unit/scripts/test_release_notes.py` : la commande de vérification est dans les notes.

**Documentation.** Page *CI et chaîne d'approvisionnement* (publier une version, vérifier une image), section *Image Docker* du README, `CLAUDE.md`, `SECURITY.md`.

**À vérifier avant de coder** ❓

- Le nom et la dernière version des actions d'attestation, pour la provenance et pour le SBOM, et leurs SHA.
- Le comportement de l'attestation poussée vers GHCR quand le package est privé.
- La durée du scan sur une image de 4,15 Go, et le nombre de vulnérabilités de l'image de base Airflow 3.4. Ce nombre décide de D1.

## 2. Notifications des alertes (P3-3a)

### Spécification fonctionnelle

**Besoin.** Le projet a cinq règles d'alerte, deux critiques et trois avertissements. Elles ne s'affichent que dans l'interface de Prometheus (`127.0.0.1:9092/alerts`), donc personne n'est prévenu quand un DAG échoue ou quand le scheduler s'arrête.

**Comportement attendu.**

- Une alerte qui se déclenche envoie un message sur le ou les canaux configurés (Slack, e-mail, selon D2), puis un second message à sa résolution.
- Le message donne le nom de l'alerte, le DAG concerné quand il y en a un, le résumé de la règle et un lien vers la page de documentation qui explique quoi faire.
- Rythme retenu (D3) : une alerte **critique** part après 30 secondes et se répète toutes les 12 heures tant qu'elle reste active. Les **avertissements** sont regroupés sur 5 minutes et répétés une fois par jour.
- Un scheduler arrêté masque les alertes qu'il provoque lui-même : tâches bloquées en `scheduled`, runs bloqués en `queued`.
- **Sans canal configuré, rien n'est envoyé et rien n'échoue**, comme pour les métriques aujourd'hui.

**Hors périmètre.** Grafana (seconde partie de P3-3), alertes sur Kubernetes, routage par source ou par propriétaire, alertes sur les contrôles qualité en `warn` (aucune métrique ne les expose encore).

**Critères d'acceptation.**

1. `make observability-up` démarre Alertmanager, joignable sur `127.0.0.1` seulement, et Prometheus lui transmet ses alertes.
2. Avec un canal de test, un DAG qui échoue produit un message en moins de 2 minutes, puis un message de résolution.
3. Sans canal, Alertmanager démarre, ne signale aucune erreur et n'envoie rien.
4. Le webhook Slack et le mot de passe SMTP n'apparaissent dans aucun fichier suivi par git, aucune ligne de commande et aucun log.
5. La configuration est validée en CI, comme les règles le sont déjà par promtool.

### Spécification technique

**Conception.**

- **Service `alertmanager`** dans `docker-compose.yaml`, profil `observability`, avec les mêmes règles que Prometheus et le collecteur :
  - image `prom/alertmanager` épinglée par tag et digest ;
  - port publié sur `127.0.0.1` seulement ;
  - `cap_drop: [ALL]`, `no-new-privileges`, système de fichiers racine en lecture seule ;
  - réseau `observability`, configuration montée en lecture seule.
- **Configuration générée** par `scripts/alertmanager_config.py`, sur le modèle de `scripts/openlineage_transport.py` : un dictionnaire sérialisé en YAML, jamais d'interpolation de texte. Le script n'ajoute un récepteur que pour les canaux configurés. Sans canal, la configuration n'a qu'un récepteur vide.
- **Secrets** : le webhook Slack et le mot de passe SMTP sont lus dans `.env`, puis écrits dans `secrets/alertmanager/` (droits 600, ignoré par git et par `.dockerignore`). Alertmanager les lit par fichier (options `*_file`), jamais en clair dans sa configuration.
- **Prometheus** : section `alerting` dans `deploy/observability/prometheus.yml`, cible `alertmanager:9093` sur le réseau interne.
- **Routage** : regroupement par `alertname` et `dag_id`, une route par sévérité, une règle d'inhibition qui part de `AirflowSchedulerHeartbeatMissing`.
- **Règles** : chaque règle de `rules/airflow.yml` reçoit une annotation `runbook_url` vers sa section de la documentation publiée.

**Fichiers touchés.** `docker-compose.yaml`, `deploy/observability/prometheus.yml`, `deploy/observability/rules/airflow.yml`, nouveau `scripts/alertmanager_config.py`, `Makefile` (cible de génération appelée par `observability-up`), `.gitignore`, `.dockerignore`, `.github/dependabot.yml` (l'écosystème `docker-compose` couvre la nouvelle image).

**Tests.**

- Tests unitaires du compose : image épinglée, port sur `127.0.0.1`, durcissement identique à Prometheus.
- Tests du script : aucun secret dans la sortie standard ni dans le fichier de configuration, récepteur vide sans canal.
- Validation par `amtool check-config` en CI, par l'image d'Alertmanager comme pour promtool.
- Test d'intégration d'envoi vers un récepteur webhook local, sauté sans Docker sauf `REQUIRE_ALERTMANAGER=1`.

**Documentation.** Page d'observabilité (activer un canal, lire une alerte), page des commandes pour la nouvelle cible, section *Observability* de `CLAUDE.md` (Alertmanager sort de la liste « Not done »).

**À vérifier avant de coder** ❓

- La dernière version d'Alertmanager et la prise en charge des options `*_file` pour Slack et SMTP dans cette version.
- L'outil de test des envois : un petit récepteur webhook local, ou un serveur SMTP de test.
- Le format Slack à retenir : webhook entrant ou application.

## 3. Dérive de schéma (P5-9)

### Spécification fonctionnelle

**Besoin.** Un fournisseur ajoute, retire, renomme ou déplace une colonne, ou change le format d'une valeur. Aujourd'hui, le fichier échoue au contrôle d'en-tête avec un message technique, ou ses valeurs deviennent nulles. L'utilisateur doit savoir ce qui a changé et décider, source par source, si le changement bloque l'ingestion.

**Comportement attendu.**

- Avant de lire un fichier, le job compare son schéma observé au schéma attendu. Il détecte cinq cas :
  - colonne **ajoutée** ;
  - colonne **retirée** ;
  - colonnes **réordonnées** ;
  - **type incompatible** : aucune valeur non vide de l'échantillon ne se convertit dans le type déclaré (seuil D5) ;
  - **renommage probable** : une colonne retirée et une colonne ajoutée aux noms proches. Ce cas sert seulement à expliquer, il ne déclenche aucune politique.
- Le schéma attendu est `columns_type` quand il existe (CSV, TXT). Sinon, c'est le schéma observé du dernier fichier `processed` de la même source (Parquet, XLSX, sources par défaut). Le premier fichier d'une source sert de référence et ne déclenche rien.
- La politique se déclare dans le YAML de la source, avec ces valeurs par défaut :

```yaml
schema_drift:
  on_added: warn        # ignore | warn | fail
  on_removed: fail
  on_reordered: fail
  on_type_change: fail
```

- `ignore` : rien n'est signalé. `warn` : le fichier passe en `processed` et la dérive est enregistrée. `fail` : le fichier passe en `failed` avec un message lisible, et rien n'est écrit dans le lake pour ce fichier.
- Le message dit ce qui a changé, par exemple `schema drift: removed [country]; added [pays] (renommage probable de country)`.
- Une colonne ajoutée acceptée (`warn`, `ignore`) n'est pas écrite (D6). Des colonnes réordonnées acceptées sont lues par leur nom et écrites dans l'ordre déclaré.
- Un run dont un fichier échoue pour dérive se termine avec le **code 7**, déterministe, donc jamais relancé automatiquement. Après correction du YAML, l'utilisateur relance par *Clear* de la tâche de lecture.

**Hors périmètre.** Correction automatique du YAML (P5-10, puis correcteur de la phase 2), évolution du staging dbt quand une colonne est ajoutée, dérive à l'intérieur d'une colonne JSON.

**Critères d'acceptation.**

1. Une fixture par cas de dérive, lue par chaque moteur, donne le même statut, le même message et le même code de sortie.
2. `warn` laisse le fichier en `processed`, `fail` le passe en `failed` avec le code 7.
3. Une source sans `columns_type` détecte la dérive par rapport au fichier précédent.
4. Les sources existantes sans section `schema_drift` gardent leur comportement sur des fichiers conformes.

### Spécification technique

**Conception.**

- **Observation.** Nouveau module `pipeline/schema/observe.py`, sans Spark ni Airflow. Il lit l'en-tête et un échantillon fixe (les 1 000 premières lignes, pour une sortie déterministe) avec Polars, et le schéma Parquet avec pyarrow. Il juge la convertibilité d'une valeur avec les règles de `from_text`. Ces règles passent dans `pipeline/schema/`, car le job Spark ne doit pas importer `pipeline/engine/polars`. Les deux moteurs l'appellent par une nouvelle méthode `Engine.observe_schema(path, config)` : la parité est obtenue par construction.
- **Comparaison.** Module pur `pipeline/schema/drift.py` : `compare(expected, observed, policy) -> DriftReport`. Il produit la liste des écarts, le statut de chacun et le message. Le renommage probable repose sur une similarité de noms (`difflib`, seuil 0,8).
- **Lecture par nom.** Quand une dérive est acceptée, le schéma positionnel passé au reader est construit dans l'ordre observé du fichier : types déclarés pour les colonnes connues, `string` pour les colonnes ajoutées. Les colonnes ajoutées sont ensuite retirées et les autres remises dans l'ordre déclaré. La conversion reste celle du parser CSV de chaque moteur, donc identique à aujourd'hui.
- **Orchestration.** Dans `pipeline/jobs/ingest.py`, l'observation et la comparaison passent avant `engine.read`. Une dérive bloquante lève `SchemaDriftFailed` : le fichier passe en `failed` et rien n'est écrit.
- **Mémoire du schéma.** Nouvelle colonne `observed_schema` (JSONB) dans `file_list`, ajoutée par `utils/SQL/script_tables.sql`, qui reste idempotent. Elle sert de référence aux sources sans `columns_type`, y compris celles qui n'ont pas de zone staging.
- **Résultats.** Quand la source a une zone staging, une ligne par cas de dérive rejoint `quality/<table>` : `check_type: schema_drift`, détail JSON dans `message`, la politique dans `check_definition`.
- **Code de sortie.** `EXIT_SCHEMA_DRIFT = 7` dans `utils/exit_codes.py`, avec son sens et son ajout à `NO_RETRY`. `final_exit_code` applique la priorité retenue en D4.
- **Configuration.** Section `SchemaDriftSection` dans `pipeline/config/models.py`, `extra="forbid"`. Une politique autre que `fail` sur `on_reordered` exige une source CSV avec en-tête.

**Fichiers touchés.** `pipeline/schema/` (nouveau), `pipeline/engine/base.py`, les deux moteurs, `pipeline/jobs/ingest.py`, `pipeline/config/models.py`, `utils/exit_codes.py`, `utils/failure_alert.py`, `utils/SQL/script_tables.sql`, `utils/functions_utils.py` (lecture et écriture de `observed_schema`).

**Tests.** `tests/unit/schema/test_p5_9_*.py` pour la comparaison (pur, rapide) ; fixtures par cas et par moteur ; extension du test doré ; codes de sortie et absence de relance pour 7 dans l'opérateur Spark et la tâche Polars ; un cas `dag.test()` en `fail`.

**Documentation.** Page de configuration (`schema_drift`, avec un exemple validé par les tests), page d'exploitation (code 7, lire une dérive, relancer), `CLAUDE.md` (codes de sortie, architecture), note de conception.

**À vérifier avant de coder** ❓

- Un chemin distribué (`hdfs://`, `s3://`) sous Spark : Polars ne le lit pas forcément, il faut alors observer le schéma par Spark.
- Le coût d'une seconde ouverture du fichier pour l'échantillon sur de gros fichiers.
- Le comportement de Spark avec un schéma positionnel construit dans l'ordre observé et `enforceSchema: false`.

## 4. Quarantaine des lignes non conformes (P5-13)

### Spécification fonctionnelle

**Besoin.** Aujourd'hui, une ligne non conforme a deux issues, toutes deux mauvaises :

- une valeur qui ne se convertit pas dans le type déclaré devient nulle, sans trace ;
- une ligne qui échoue à un contrôle bloquant fait échouer tout le fichier, et les lignes correctes n'atteignent pas le staging.

L'utilisateur veut écarter les lignes fautives avec leur raison, garder les autres, et retrouver les lignes écartées.

**Comportement attendu.** La quarantaine est optionnelle et se déclare par source :

```yaml
quarantine:
  max_ratio: 0.05       # au-delà de 5 % de lignes écartées, le fichier entier échoue
quality:
  checks:
    - {type: not_null, column: order_id, severity: quarantine}
    - {type: range, column: amount, min: 0, severity: quarantine}
```

- **Valeurs non convertibles.** Avec une section `quarantine`, une ligne dont une colonne déclarée contient un texte non vide qui ne se convertit pas va en quarantaine, au lieu d'entrer en staging avec une valeur nulle.
- **Contrôles ligne à ligne.** Une nouvelle sévérité `quarantine` vaut pour `not_null`, `accepted_values`, `range` et `regex`. Les lignes en échec vont en quarantaine, les autres en staging. `unique` et `row_count` portent sur l'ensemble du fichier et refusent cette sévérité.
- **Seuil.** Si la part de lignes écartées dépasse `max_ratio`, le problème est systématique : le fichier échoue comme sur un contrôle bloquant (code 6) et rien n'entre en staging.
- **Lignes écartées.** Elles sont lisibles dans `quarantine/<table>/`, avec les valeurs d'origine en texte et la liste de leurs raisons, par exemple `conversion: amount='12,5' vers double` ou `not_null(order_id)`.
- **Statut.** Le fichier reste `processed` sous le seuil. Le nombre de lignes écartées apparaît dans les résultats qualité et dans le log.
- **Raw inchangé.** La zone raw garde toutes les lignes, trace du fichier reçu.

**Hors périmètre.** Correction ou réinjection automatique des lignes écartées, modèles dbt sur la quarantaine, quarantaine pour les doublons.

**Critères d'acceptation.**

1. Un fichier de 100 lignes dont 3 sont fautives donne 97 lignes en staging, 3 en quarantaine avec leurs raisons, le statut `processed` et le code 0. Le résultat est identique avec les deux moteurs.
2. Au-delà du seuil, le fichier passe en `failed` avec le code 6, et le staging de ce fichier est vide.
3. Une relance réécrit exactement la partition de quarantaine du fichier.
4. Sans section `quarantine` ni sévérité `quarantine`, le comportement ne change pas.
5. `severity: quarantine` sur `unique` ou `row_count` est refusé au chargement, avec un message explicite.

### Spécification technique

**Conception.**

- **Configuration.** `QuarantineSection` (`max_ratio`, entre 0 et 1, défaut 0,05) dans `pipeline/config/models.py`. Valeur `quarantine` ajoutée à la sévérité dans `pipeline/config/quality.py`, avec une validation par type de contrôle. Préfixe `quarantine/` réservé, comme `quality/`, et propriété `quarantine_target`.
- **Un prédicat par contrôle.** Chaque moteur expose le prédicat « ligne en échec » de chaque contrôle ligne à ligne. L'agrégation actuelle et la quarantaine utilisent ce même prédicat, ce qui évite deux définitions qui divergent.
- **Ordre dans `write_to_lake`.** Raw, nettoyage pour le staging, séparation des lignes non convertibles, séparation par contrôles `quarantine`, contrôles restants sur les lignes gardées, contrôle du seuil, écriture de la quarantaine, puis du staging.
- **Détection des valeurs non convertibles.** Avec Polars, le texte est lu avant la conversion : une valeur non vide convertie en nulle se repère directement. Avec Spark, la piste est l'option `columnNameOfCorruptRecord` du mode `PERMISSIVE`, à valider (❓).
- **Table de quarantaine.** Colonnes déclarées en texte, `quarantine_reasons` (liste de textes), puis les colonnes techniques `lake_file_id` et `lake_ingested_at`. Les deux writers produisent le même schéma Parquet.
- **Idempotence.** La partition de quarantaine du fichier est retirée en début de traitement, comme celle des résultats qualité.
- **Lignage.** La table de quarantaine est déclarée en sortie, avec le même nom pour les deux moteurs (`utils/lake_lineage.py`).

**Fichiers touchés.** `pipeline/config/models.py`, `pipeline/config/quality.py`, `pipeline/jobs/ingest.py`, `pipeline/engine/base.py`, `pipeline/quality/checks.py`, `pipeline/engine/polars/quality.py`, `pipeline/engine/polars/reader.py`, les readers Spark, les deux writers, `storage/lake_layout.py`, `utils/lake_lineage.py`.

**Tests.** `test_p5_13_*` : validation de la configuration, séparation par moteur, extension du test doré (partitions, schémas, lignes de quarantaine), seuil, idempotence, nom de lignage.

**Documentation.** Page de configuration (`quarantine`, sévérité `quarantine`), page d'exploitation (lire la quarantaine avec DuckDB), section *Quality checks* de `CLAUDE.md`, note de conception.

**À vérifier avant de coder** ❓

- Que `columnNameOfCorruptRecord` de Spark 4.3 marque exactement les lignes que la règle Polars désigne : texte vide, espaces, valeurs partiellement convertibles.
- Le coût mémoire d'une séparation de plus sur les gros fichiers.
- La place de la quarantaine par rapport à la déduplication du nettoyage : avant ou après.

## 5. Onboarding depuis un fichier exemple (P5-5)

### Spécification fonctionnelle

**Besoin.** Ajouter une source oblige aujourd'hui à écrire un YAML à la main : options du moteur, `columns_type` dans l'ordre exact du fichier, motifs, contrôles. C'est la principale barrière à l'usage pour quelqu'un qui découvre le projet.

**Comportement attendu.**

1. L'utilisateur lance `make onboard FILE=data/ventes_2026-12-01.csv NAME=ventes`.
2. La commande lit un échantillon du fichier et écrit `config/sources/ventes.yaml`. Chaque choix inféré y est expliqué par un commentaire.
3. Le terminal résume ce qui a été déduit et liste les points à vérifier : encodage de repli, séparateur ambigu, colonne entièrement vide.
4. L'utilisateur relit le YAML, l'ajuste et le commite. Le DAG `ingest__ventes` apparaît au parsing suivant, et `make dbt-codegen` produit le staging.

**Ce que la commande infère**, d'après la fiche du backlog :

- le format, par l'extension ;
- le séparateur et la présence d'un en-tête ;
- l'encodage : UTF-8, BOM, sinon un repli signalé ;
- le schéma neutre, avec `int` si les valeurs tiennent sur 32 bits et `long` sinon, dates et horodatages compris ;
- le motif de fichier, chiffres et dates du nom remplacés par `*` (`ventes_*.csv`) ;
- les options, écrites avec les noms du moteur choisi.

**Ce qu'elle propose**, toujours en `warn`, chaque contrôle avec un commentaire qui donne la raison observée :

- `not_null` sur les colonnes sans valeur nulle dans l'échantillon ;
- `unique` sur une colonne `id` ou `*_id` entièrement distincte ;
- `accepted_values` sur une colonne texte d'au plus 10 valeurs distinctes ;
- `row_count` avec `min: 1` ;
- les bornes de `range` observées, en commentaire seulement ;
- la section `schema_drift` avec ses valeurs par défaut (P5-9), et un exemple de section `quarantine` en commentaire (P5-13).

**Règles.**

- Le YAML est validé par `SourceConfig` avant d'être écrit.
- La commande refuse un nom déjà pris, ou des motifs qui recouvrent ceux d'une autre source.
- Elle refuse d'écraser un fichier existant sans `FORCE=1`.
- La sortie est déterministe : le même fichier donne le même YAML, octet pour octet.
- Aucune donnée ne quitte la machine, aucun LLM n'est appelé.
- Les valeurs proposées pour `accepted_values` viennent des données et seront commitées. Elles sont limitées aux textes courts, et le résumé rappelle de vérifier qu'aucune n'est une donnée personnelle.

**Hors périmètre.** Inférence par LLM, interface graphique, onboarding de sources non fichiers, choix automatique d'un horaire (`schedule` reste manuel).

**Critères d'acceptation.**

1. Les fixtures CSV (`;` en latin-1, `,` avec en-tête), XLSX et Parquet donnent des YAML valides.
2. Relu avec le YAML produit, chaque fixture ne donne aucune colonne entièrement nulle à cause d'un mauvais type, avec chaque moteur capable de la lire (la fixture latin-1 est réservée à Spark, voir D7).
3. Deux exécutions sur le même fichier donnent le même YAML.
4. Un nom déjà pris, des motifs qui se recouvrent et un fichier existant sans `FORCE=1` sont refusés, avec un message qui dit quoi faire.

### Spécification technique

**Conception.**

- **Point d'entrée.** `scripts/onboard_source.py` (argparse) et la cible `make onboard` (`FILE`, `NAME`, `ENGINE`, `OUTPUT`, `FORCE`). La logique vit dans `pipeline/onboarding/`, importable sans Airflow ni Spark, avec Polars seulement, même pour une source Spark.
- **Inférence des types.** L'échantillon est lu en texte, puis chaque colonne est essayée dans l'ordre `boolean`, `int`, `long`, `double`, `date`, `timestamp`, et `string` par défaut. Les règles de conversion sont celles de `pipeline/schema/` (P5-9), ce qui garantit qu'un type proposé se relit sans perte.
- **Séparateur.** Il est choisi parmi `,`, `;`, tabulation et `|`, sur la régularité du nombre de champs dans les premières lignes. En cas d'égalité, le choix est signalé.
- **Collisions.** Les sources existantes sont chargées par `SourceRegistry.load_valid`. Le nom et les motifs proposés sont testés contre elles, ainsi que la règle des tables du lake non imbriquées.
- **Écriture.** Le YAML est construit comme un dictionnaire et validé par `SourceConfig`. Un petit rendu déterministe ajoute les commentaires, puis le texte produit est relu et comparé au dictionnaire. Aucune nouvelle dépendance n'est ajoutée.

**Fichiers touchés.** `pipeline/onboarding/` (nouveau), `scripts/onboard_source.py` (nouveau), `Makefile`, fixtures dans un nouveau dossier `tests/fixtures/onboarding/`.

**Tests.** `test_p5_5_*` : inférences par fixture, déterminisme, refus (nom, motifs, écrasement), aller-retour texte et dictionnaire, relecture de chaque fixture par les deux moteurs avec le YAML produit.

**Documentation.** Page de configuration des sources (`docs/configuration/sources.md`), où l'onboarding devient la voie par défaut, page des commandes (cible `onboard`, exigée par `test_docs_setup.py`), section *Adding a source* de `CLAUDE.md`, note de conception.

**À vérifier avant de coder** ❓

- Polars n'accepte que `utf8` et `utf8-lossy` comme encodage. Un fichier latin-1 ne se lit donc pas avec le moteur Polars. La commande doit le dire et proposer de convertir le fichier ou de choisir Spark (D7).
- Un classeur XLSX à plusieurs feuilles : prendre la première et le signaler, ou exiger un paramètre.
- Les formats de date reconnus, qui doivent être exactement ceux que les deux moteurs relisent.

## Décisions

Les neuf décisions ont été tranchées le 11 décembre 2026 : sept propositions validées telles quelles, D3 et D8 modifiées.

| ID | Question | Proposition | Bloque | Statut |
| --- | --- | --- | --- | --- |
| D1 | Le scan de l'image bloque-t-il la publication ? | Rapport seul en 1.1.0, puis bloquant après tri des résultats, comme pour `trivy-images`. | P5-14 | Validée |
| D2 | Quels canaux de notification ? | Slack et e-mail pris en charge, Slack testé en premier. | P3-3 | Validée |
| D3 | Quel rythme d'envoi ? | Retenu : critique après 30 s, répété toutes les 12 h. Avertissement regroupé sur 5 min, répété une fois par jour. | P3-3 | Modifiée |
| D4 | Quel code de sortie quand un run mélange dérive et échec qualité ? | 7 passe avant 6, car il faut déjà corriger le YAML. Le code 1 reste prioritaire dès qu'un échec n'est pas déterministe. | P5-9 | Validée |
| D5 | À partir de quand un type devient-il incompatible ? | Quand 100 % des valeurs non vides de l'échantillon ne se convertissent pas. En dessous, c'est le rôle de la quarantaine. | P5-9 | Validée |
| D6 | Une colonne ajoutée et acceptée est-elle écrite ? | Non, ni en raw ni en staging. Elle est seulement listée dans la dérive, ce qui évite des schémas raw différents d'un fichier à l'autre. | P5-9 | Validée |
| D7 | Que faire d'un fichier latin-1 avec le moteur Polars ? | L'onboarding le signale et propose `engine: spark`. La doc explique comment convertir le fichier en UTF-8. | P5-5 | Validée |
| D8 | Ajouter les nouveaux ID au backlog ? | Retenu : P5-13 et P5-14 créés, P3-3 découpé en P3-3a (notifications) et P3-3b (Grafana), dans une PR de backlog dédiée avant tout développement (PR #80), car /modernize ne trouve pas une entrée absente du backlog. | Toutes | Modifiée |
| D9 | Où vivent ces specs pendant le développement ? | Chacune devient la note de conception de sa branche dans `docs/architecture/`, là où l'agent `airflow-modernizer` la lit. | Toutes | Validée |
