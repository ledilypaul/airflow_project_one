# P3-3a — Notifications des alertes (Alertmanager)

- **Date :** 2026-12-12
- **Branche :** `feat/p3-3a-alertmanager` (depuis `develop`)
- **Backlog :** fiche P3-3a ; spécification : `2026-12-12-jalon-fiabilisation-specs.md`, section 2 (décisions D2 et D3)

## Pourquoi

Les cinq règles de `deploy/observability/rules/airflow.yml` ne s'affichaient que dans l'interface de
Prometheus : personne n'était prévenu d'un DAG en échec ou d'un scheduler arrêté. Alertmanager reçoit
les alertes de Prometheus et les envoie sur Slack et/ou par e-mail.

## Ce qui change

- **Service `alertmanager`** (`docker-compose.yaml`) : `prom/alertmanager:v0.35.1@sha256:4e3d...9e36`
  (digest de l'index multi-architecture lu par `docker buildx imagetools inspect`), profil et réseau
  `observability`, port `127.0.0.1:9093`, `cap_drop: [ALL]`, `no-new-privileges`, racine en lecture
  seule, `mem_limit: 256m`, clustering coupé (`--cluster.listen-address=`, pas de port 9094).
  `/alertmanager` (silences, journal des notifications) est un `tmpfs`.
- **Prometheus** : section `alerting` vers `alertmanager:9093`.
- **`scripts/alertmanager_config.py`** (modèle de `openlineage_transport.py`) : construit un
  dictionnaire, le sérialise avec `yaml.safe_dump` (jamais de texte interpolé) et l'écrit dans
  `secrets/alertmanager/` avec les fichiers secrets, en droits 600 (dossier 700). Cible
  `make alertmanager-config`, appelée par `make observability-up`.
- **Canaux (D2)** : variables `ALERTMANAGER_*`, lues dans l'environnement puis dans `.env` (ou
  `ENV_FILE`) ; l'environnement l'emporte. Slack par webhook entrant ; e-mail avec
  `ALERTMANAGER_SMTP_SMARTHOST`, `ALERTMANAGER_SMTP_FROM`, `ALERTMANAGER_EMAIL_TO`, et en option
  utilisateur et mot de passe. Un récepteur par canal configuré, plus un récepteur vide `none`. Sans
  canal, la route de chaque gravité n'a pas d'enfant et retombe sur `none` : rien n'est envoyé. Un
  canal incomplet ou invalide est ignoré avec un avertissement qui nomme la variable, jamais la
  valeur : l'observabilité ne casse pas le pipeline.
- **Rythme (D3)** : critique `group_wait 30s`, `repeat_interval 12h` ; avertissement `group_wait 5m`,
  `repeat_interval 24h`. Choix à moi, que D3 ne fixe pas : `group_interval` de 1 min (critique) et
  5 min (avertissement), qui règle le délai du message de résolution.
- **Routage** : `group_by: [alertname, dag_id]`, une route par gravité, chacune vers tous les canaux
  (`continue`). Inhibition : `AirflowSchedulerHeartbeatMissing` masque `AirflowTaskStuckScheduled` et
  `AirflowDagRunStuckQueued` (sans `equal` : le heartbeat n'a aucun label en commun avec elles).
- **`runbook_url`** sur chacune des cinq règles : page d'observabilité publiée, ancre = nom de la
  règle en minuscules ; la page a une section par règle (« Que faire quand une alerte part »).
- **Secrets** : `secrets/` dans `.gitignore` et `.dockerignore`. Alertmanager lit le webhook par
  `api_url_file` et le mot de passe par `auth_password_file`.
- **CI** : `REQUIRE_ALERTMANAGER=1` dans l'étape de tests de `ci.yml`. Dependabot (écosystème
  `docker-compose`) couvre déjà la nouvelle image : aucune règle `ignore` ajoutée (Alertmanager n'a
  pas de ligne LTS).

## Faits vérifiés (2026-12-12)

- Dernière version : `gh api repos/prometheus/alertmanager/releases/latest` donne `v0.35.1`
  (2026-11-24) ; `amtool --version` dans l'image : 0.35.1.
- Le champ Slack s'appelle **`api_url_file`**, pas `webhook_url_file` (documentation de la v0.35.1,
  `configuration.md`) ; `auth_password_file` existe pour l'e-mail et exclut `auth_password`.
- L'image tourne en `nobody` (65534) par défaut, expose 9093 et fournit `wget` (healthcheck).
- Prometheus voit Alertmanager (`/api/v1/alertmanagers` : `activeAlertmanagers`) après
  `make observability-up`, qui démarre les trois conteneurs ; `make observability-down` les retire.
- `amtool check-config` accepte les configurations générées (sans canal, Slack, e-mail, les deux) et
  refuse une configuration cassée. Il **ne lit pas** les fichiers `*_file` (un fichier supprimé passe).
- Un vrai Alertmanager (l'image du compose, `--network host`) lit le webhook dans son fichier, envoie un
  message `[FIRING]` à un récepteur HTTP local, puis `[RESOLVED]`, avec le DAG et le `runbook_url`, et
  n'envoie pas l'alerte inhibitée par le heartbeat. `amtool config routes test` confirme que chaque
  gravité atteint les deux canaux.
- Le notifier Slack échoue (et réessaie à chaque `group_interval`) si le webhook ne répond pas `ok` :
  le récepteur de test répond `ok`, comme Slack.
- Les conteneurs lancés par `make observability-up` ont la racine en lecture seule, `cap_drop ALL`,
  `no-new-privileges` et l'utilisateur de l'hôte (relevés par `docker inspect`).

## Choix et limites connus

- **Le conteneur tourne sous l'identifiant de l'utilisateur de l'hôte** (`ALERTMANAGER_UID` /
  `ALERTMANAGER_GID`, exportés par le Makefile, repli 1000) : les fichiers secrets sont en 600 et
  appartiennent à celui qui a lancé le générateur, `nobody` ne les lirait pas. Un lancement direct de
  `docker compose` hors Makefile avec un autre identifiant doit les exporter. Non vérifié avec Docker
  en mode rootless ni sur macOS.
- **État en mémoire** : un redémarrage perd les silences et le journal des notifications ; une alerte
  encore active est alors renvoyée.
- **Le format Slack est le webhook entrant** (le plus court, aucun jeton d'application ni OAuth). Une
  application Slack (jeton, `chat.postMessage`) demanderait `http_config.authorization` et une
  décision de canal ; non faite.
- **TLS** : le client SMTP d'Alertmanager exige TLS par défaut ; un serveur de test sans TLS (par
  exemple MailHog ou Mailpit) demanderait `require_tls: false`, non exposé ici.
- Pas d'authentification sur `127.0.0.1:9093` (comme Prometheus et le collecteur) ; pas de routage par
  source ou par propriétaire, pas d'alerte Kubernetes (hors périmètre de la fiche).

## NON vérifié

- **Un envoi réel vers Slack** : seul un récepteur HTTP local, qui répond `ok`, a reçu des messages.
  Le rendu du message (titre, texte, mise en forme Slack) n'a pas été vu dans Slack.
- **Un e-mail réel** : aucun serveur SMTP n'a été joint. Le bloc `email_configs` est validé par
  `amtool check-config`, rien de plus ; l'authentification, le TLS et le rendu du texte sont non
  testés.
- Le critère « un DAG en échec produit un message en moins de 2 minutes » : non mesuré de bout en bout
  (DAG réel, Airflow, métriques, Prometheus, Alertmanager). On sait seulement que le délai propre à
  Alertmanager est de 30 s pour une alerte critique ; Prometheus ajoute son scrape (30 s), son
  évaluation (30 s) et le délai de l'export OTel (15 s).
- L'état de santé (`healthy`) du conteneur : le healthcheck est configuré, son passage à `healthy`
  n'a pas été observé (le conteneur était encore en `starting` à l'arrêt).
- L'exécution de la CI sur GitHub (le test d'intégration a tourné en local seulement).
