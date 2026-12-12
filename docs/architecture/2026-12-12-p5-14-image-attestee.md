# P5-14 — Image publiée scannée, SBOM et attestation de provenance

- **Date :** 2026-12-12
- **Branche :** `feat/p5-14-image-attestee` (depuis `develop`)
- **Backlog :** fiche P5-14 ; spécification : `2026-12-12-jalon-fiabilisation-specs.md`, section 1

## Pourquoi

`release.yml` publiait l'image sur GHCR sans la scanner ni la signer : rien ne prouvait qu'elle
vienne de ce dépôt, ni ce qu'elle contient, ni ses vulnérabilités connues.

## Ce qui change

Tout est dans le job `image` de `.github/workflows/release.yml`, dans cet ordre :

1. `make image` (inchangé).
2. **Scan Trivy de l'image locale, avant le push**, par l'image officielle
   `ghcr.io/aquasecurity/trivy:0.70.0@sha256:be11...a41e`, recopiée de `TRIVY_IMAGE` du job
   `trivy-images` de `ci.yml` (un test garde les deux égales ; pas de `trivy-action`).
   `--severity HIGH,CRITICAL --ignore-unfixed`, `.trivyignore` lu (répertoire de travail du
   conteneur = le dépôt, monté en lecture seule). **D1 : rapport seul** : un scan JSON, converti
   en tableau pour le journal (`trivy convert`), un `::warning::` récapitulatif puis un par
   vulnérabilité, aucun code de sortie sur les constats.
3. **SBOM CycloneDX** par le même Trivy (`--format cyclonedx` : composants seulement, les
   vulnérabilités n'y sont pas par défaut).
4. Push, puis lecture du digest dans `docker inspect` (`RepoDigests`, le digest du registre),
   refusé s'il n'a pas la forme `sha256:<64 hex>`.
5. **Attestations** sur `ghcr.io/<owner>/<repo>` + ce digest, `push-to-registry: true` :
   `actions/attest-build-provenance` v4.2.2 (provenance SLSA) et `actions/attest` v4.2.2 (SBOM).
6. Le SBOM part en artefact (`actions/upload-artifact` v7.0.2) ; `github-release` le télécharge
   (`actions/download-artifact` v8.0.2) dans `dist/`, donc `gh release create/upload dist/*` le joint.

Permissions du job `image` : `packages: write`, `id-token: write`, `attestations: write` (liste
blanche du test mise à jour). `scripts/release_notes.py` ajoute `gh attestation verify
oci://<image>:X.Y.Z --owner <owner>` (le propriétaire est le segment qui suit `ghcr.io/`).

## Faits vérifiés (2026-12-12)

- **Actions** (releases et README lus par `gh api`, SHA résolus par `git/ref/tags/<tag>`, tous des
  tags légers donc des commits) : `actions/attest-build-provenance` v4.2.2 `4d101475...`,
  `actions/attest` v4.2.2 `1e69f48a...`, `actions/upload-artifact` v7.0.2 `cf430e03...`,
  `actions/download-artifact` v8.0.2 `9000827c...`. Depuis la v4, `attest-build-provenance` n'est
  qu'un wrapper d'`actions/attest` (« new implementations should use `actions/attest` »), et
  `actions/attest-sbom` est **dépréciée** au profit d'`actions/attest` (mêmes entrées) : le SBOM
  est donc attesté par `actions/attest` avec `sbom-path`. La provenance garde
  `attest-build-provenance`, comme la fiche le demande.
- **`create-storage-record`** vaut `true` par défaut avec `push-to-registry` et demande la
  permission `artifact-metadata` (README d'`actions/attest`). Il est mis à `false` pour rester
  dans la liste blanche de la fiche ; `gh attestation verify` n'en dépend pas à ma connaissance
  (non testé).
- **Plan GitHub** : les attestations sont disponibles pour les dépôts publics sur tous les plans ;
  un dépôt privé exige Enterprise Cloud (README des actions). Le dépôt est public.
- **Trivy en local**, sur l'image `airflow-project-one:p5-8` déjà présente sur la machine (**pas**
  l'image qui sera publiée : un ancien tag de développement), avec l'image Trivy épinglée :
  - le scan JSON passe, `trivy convert --format table` lit ce JSON, `--format cyclonedx` produit un
    SBOM de 4,7 Mo (limite des actions d'attestation : 16 Mo) ;
  - **459 constats** HIGH/CRITICAL avec correctif (454 HIGH, 5 CRITICAL), Debian 13 ;
  - durée : 2 min 32 s pour le premier scan (téléchargement de la base de vulnérabilités compris),
    puis 40 s pour le SBOM, cache chaud. Machine WSL2, pas un runner GitHub.
  Ces 459 constats justifient D1 (rapport seul) : un scan bloquant échouerait à la première
  publication. `.trivyignore` n'existe pas encore dans le dépôt : Trivy tourne sans.

## Non vérifié

- **Aucun run réel du workflow** (il ne tourne que sur GitHub, sur un tag ou à la main) : l'ordre
  des steps et le contenu sont vérifiés par des tests lisant le YAML et le YAML se charge, rien de
  plus. Les critères d'acceptation 1 et 2 (attestation visible dans l'onglet *Attestations*,
  `gh attestation verify` qui réussit sur l'image et échoue sur une autre) restent à constater
  après la première relance manuelle.
- La **durée et le nombre de constats sur l'image réellement publiée** (4,15 Go, runner GitHub) :
  les chiffres ci-dessus sont ceux d'une image locale plus ancienne.
- **Package GHCR privé** : le comportement de l'attestation poussée vers un package privé n'a pas
  pu être vérifié (la recherche ne relie `push-to-registry` à aucune condition de plan). La
  visibilité par défaut du package d'un dépôt public et l'authentification qu'exige
  `gh attestation verify` sur un package privé ne sont pas vérifiées non plus : à confirmer au
  premier run (*Package settings* sur GitHub).
- GitHub n'affiche qu'un nombre limité d'annotations par step (limite documentée, 10 par type,
  non re-vérifiée ici) : avec des centaines de constats, le récapitulatif est affiché, tous les
  `::warning::` restent dans le journal.
- `trivy convert` : son usage a été vérifié localement mais pas dans la documentation de Trivy
  (la page SBOM ne le couvre pas). Il avertit « No enabled scanners found » et ne reproduit pas
  le résumé par cible ; le journal reste lisible.

## Laissé hors périmètre

SLSA niveau 3, signature cosign séparée, image construite à chaque PR, passage du scan en
bloquant (après tri du premier rapport réel, avec un `.trivyignore` daté).
