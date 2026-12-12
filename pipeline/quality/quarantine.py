"""Quarantaine des lignes non conformes, sans moteur (P5-13) : ce que les deux
moteurs partagent. Chacun construit ses expressions (`pipeline/engine/spark/
quarantine.py`, `pipeline/engine/polars/quarantine.py`) ; ici, le texte des
raisons et le jugement du seuil.

Une ligne est écartée quand :
- une colonne déclarée (`reader.columns_type`, csv/txt) contient un texte non vide
  qui ne se convertit pas dans son type : raison `conversion: amount='12,5' vers
  double` (le texte d'origine, tronqué à `TEXT_LIMIT` caractères, la colonne et
  le type tels que le YAML les déclare) ;
- elle échoue à un contrôle `severity: quarantine` : raison = le nom du contrôle
  (`not_null(order_id)`).

La table `quarantine/<table>` contient les colonnes déclarées **en texte** (la valeur
d'origine pour une ligne non convertible ; pour une ligne écartée par un contrôle, la
forme texte de la valeur lue), puis `quarantine_reasons`, une liste de raisons non
vide.
"""

from pipeline.config.quality import QuarantineCheck
from pipeline.quality.results import FAIL, PASS, QUARANTINE, CheckResult

# Longueur maximale du texte d'une valeur citée dans une raison.
TEXT_LIMIT = 100


def conversion_reason(column: str, text: str, declared_type: str) -> str:
    """La raison d'une valeur non convertible. Définition de référence : les moteurs
    en construisent l'expression, un test compare leurs sorties à cette fonction."""
    return f"conversion: {column}='{text[:TEXT_LIMIT]}' vers {declared_type}"


def quarantine_result(
    max_ratio: float, *, total: int, unconvertible: int, by_checks: int
) -> CheckResult:
    """Le résultat `quarantine` d'un fichier, pour `quality/<table>` : combien de
    lignes écartées sur `total` (les lignes qui ont atteint la décision : celles
    du staging, plus les non convertibles), et si le seuil est dépassé (statut
    `fail`, sévérité `error` : bloquant, déterministe, code 6)."""
    check = QuarantineCheck(max_ratio=max_ratio)
    rejected = unconvertible + by_checks
    if rejected == 0:
        return CheckResult(check, PASS, 0, total, None)
    share = f"{rejected} of {total} rows ({100 * rejected / total:.1f}%)"
    detail = f"{unconvertible} unconvertible, {by_checks} by quality checks"
    if rejected / total > max_ratio:
        message = (
            f"{share} to quarantine, above quarantine.max_ratio {max_ratio}: {detail}; "
            "the file is rejected"
        )
        return CheckResult(check, FAIL, rejected, total, message)
    return CheckResult(
        check, QUARANTINE, rejected, total, f"{share} quarantined (max_ratio {max_ratio}): {detail}"
    )
