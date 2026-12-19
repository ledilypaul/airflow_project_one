# P5-10 : explication de la dérive par un LLM

Date : 2026-12-19. Backlog : `docs/audit/2026-11-23-backlog-phase5.md`, fiche P5-10.

## Décisions

- **Pas de provider `common.ai`.** Vérifié sur PyPI : `apache-airflow-providers-common-ai` 1.3.0
  existe (Airflow >= 2.11) mais tire `pydantic-ai-slim` (`>=2.66`). Pour un seul POST JSON,
  la bibliothèque standard (`urllib`) suffit : aucune dépendance, aucun changement du lock.
  Compatibilité avec Airflow 3.4 et opérateurs de validation humaine : non vérifiées.
- **Deux protocoles** : Ollama (`/api/chat`, défaut, local) et API compatible OpenAI
  (`/v1/chat/completions`).
- **Données envoyées** : noms de colonnes, types, type de dérive, renommages probables
  (`drift_payload`). Jamais une ligne. `include_samples` de la fiche n'est pas implémenté.
- **Validation humaine** : la proposition n'est jamais appliquée ; l'application passe par une PR.
  Pas d'étape de validation dans Airflow (❓ de la fiche, laissé de côté).
- **Source des dérives** : les lignes `check_type: schema_drift` de `quality/<table>` du run
  (P5-9), lues avec pyarrow. Aucun changement du job.
- **Jamais bloquant** : `trigger_rule=all_done`, `retries=0`, toute erreur est un avertissement,
  `AirflowSkipException` sans dérive.

## Sécurité

`base_url` : https, ou http vers localhost seulement ; ni identifiants, ni paramètres, ni
fragment ; redirections non suivies (la clé ne part pas vers un autre hôte). La clé vient d'une
variable d'environnement du worker nommée par `api_key_env`. Les noms de colonnes (non fiables)
partent dans un JSON, tronqués à 100 caractères et sans caractères de contrôle ; la réponse est
tronquée à 20 000 caractères.

## Non vérifié

Un vrai Ollama ou un vrai fournisseur d'API : les tests utilisent un faux serveur local.
Le déroulement dans un vrai Airflow (`make airflow`) n'a pas été essayé.
