# P5-13 — Quarantaine des lignes non conformes

- **Backlog :** fiche P5-13 ; spécification : `2026-12-12-jalon-fiabilisation-specs.md`, section 4.
- **Usage :** `docs/configuration/qualite.md`.

## Ordre dans `write_to_lake`

Raw, séparation des lignes non convertibles, nettoyage, contrôles `quarantine`, autres contrôles
sur les lignes gardées, seuil, écriture de la quarantaine puis du staging. Les non convertibles
sortent **avant** le nettoyage (la spécification les plaçait après) : une ligne devenue toute
nulle serait retirée comme vide, et deux textes différents devenus nuls seraient fusionnés comme
doublons, sans trace. La partition de quarantaine est retirée en début de traitement
(idempotence), et avec les résultats si l'écriture du staging échoue.

## Valeurs non convertibles

- **Polars** lit le texte puis le convertit (`from_text`) : un texte non vide devenu nul se voit
  directement.
- **Spark** garde sa propre conversion, donc les options (`dateFormat`, `nanValue`...) comptent.
  `columnNameOfCorruptRecord` ne sert que de filtre : il marque aussi les lignes trop courtes ou
  trop longues, et dépend des colonnes demandées. Le critère est posé colonne par colonne, sur la
  ligne brute relue par `from_csv` : valeur nulle et texte non vide.

## Choix

- Une ligne écartée par un contrôle est écrite sous la forme texte de la **valeur lue**, pas le
  texte du fichier (écart avec la spécification). Les flottants prennent la forme Java dans les
  deux moteurs (`1.0E7`).
- La partition de quarantaine du (run, fichier) est retirée dès que la source a un staging,
  section `quarantine` ou non : sinon retirer la section laisserait des lignes à la fois gardées
  et écartées.
- Un contrôle `quarantine` qui ne peut pas s'exécuter (`error`) est bloquant : ses lignes
  entreraient en staging en silence.
- Au-delà de `max_ratio`, la quarantaine n'est pas écrite : le fichier entier est rejeté, raw le
  contient et `quality/<table>` donne les comptes.
- Le dénominateur est le nombre de lignes du staging nettoyé plus les non convertibles.

## Non fait

Réinjection des lignes écartées, modèles dbt sur la quarantaine, doublons. Coût mémoire sur un
gros fichier : non mesuré.
