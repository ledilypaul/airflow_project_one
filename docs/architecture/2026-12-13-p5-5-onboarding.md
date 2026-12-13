# P5-5 — Onboarding depuis un fichier exemple

- **Backlog :** fiche P5-5 ; spécification : `2026-12-12-jalon-fiabilisation-specs.md`, section 5.
- **Usage :** `docs/configuration/sources.md`.

## Réponses aux points « à vérifier »

- **Latin-1 (D7) :** un fichier non UTF-8 est lu comme ISO-8859-1, avec `engine: spark` et un
  avertissement, sauf s'il a des octets 0x80-0x9F (Windows-1252, que Spark 4.3 ne lit pas) ou des
  séquences UTF-8 : il est alors refusé. `ENGINE=polars` est alors refusé. UTF-16 est refusé.
- **Plusieurs feuilles XLSX :** la première, signalée.
- **Dates :** celles de `pipeline/schema/convert.py` (ISO seulement), relues par les deux moteurs.

## Choix

- L'inférence des types est celle de la dérive de schéma (`infer_columns`, 1 000 lignes).
- En-tête : la première ligne ne contient aucun nombre, date ni booléen. Un fichier tout en texte
  est donc supposé avoir un en-tête.
- Restent en `string` : zéros en tête, entiers plus grands que `long`.
- Motifs : l'intersection de deux motifs est calculée ; un `[...]` compte comme `?` (au pire un
  refus de trop).
- Sous Spark, `escape: '"'` est toujours écrit (RFC 4180, comme Polars) ; `multiLine: true` quand
  l'échantillon le demande.
- `accepted_values` n'est proposé que sur des valeurs répétées (au plus une distincte pour deux
  lignes), plus strict que la spécification : sinon e-mails et noms seraient commités.

## Limites

Ce qui n'apparaît qu'après la ligne 1 000 n'est pas vu (type, guillemets, champ multiligne).
