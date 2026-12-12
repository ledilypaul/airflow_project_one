# Politique de sécurité

## Versions maintenues

Seule la dernière version publiée reçoit des correctifs de sécurité.

| Version | Maintenue |
| ------- | --------- |
| 1.0.x   | oui       |
| < 1.0   | non       |

## Signaler une vulnérabilité

**N'ouvrez pas d'issue publique.** Signalez la vulnérabilité en privé depuis l'onglet
[*Security*](https://github.com/ledilypaul/airflow_project_one/security/advisories/new) du dépôt
(*Report a vulnerability*).

Indiquez la version ou le commit concerné, les étapes pour reproduire et l'impact que vous voyez.
Un accusé de réception est envoyé sous 7 jours. Si la vulnérabilité est confirmée, un correctif et
un avis de sécurité sont publiés, avec votre nom si vous le souhaitez. Si elle ne l'est pas, la
réponse explique pourquoi.

## Vérifier l'image publiée

Chaque version publie l'image sur GHCR avec une attestation de provenance signée (SLSA Build niveau 2,
Sigstore) et une attestation de son SBOM CycloneDX, qui est aussi joint à la release. L'image est
scannée par Trivy avant sa publication ; le rapport est dans le journal du workflow, sans blocage
pour l'instant. Pour vérifier qu'une image a été construite par ce dépôt :

```bash
gh attestation verify oci://ghcr.io/ledilypaul/airflow_project_one:X.Y.Z --owner ledilypaul
```

## Périmètre

Le projet est un outil de développement : le `docker-compose.yaml` et le déploiement Kubernetes
(kind, un nœud) ne sont pas durcis pour la production. Les limites connues sont décrites dans la
documentation, pages *CI et chaîne d'approvisionnement* et *Kubernetes*.
