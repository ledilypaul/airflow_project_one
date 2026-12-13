"""Propose the reading config of a new source from a sample file (P5-5).

``make onboard FILE=data/sales_2026-12-01.csv NAME=sales`` writes
``config/sources/sales.yaml`` (under ``PIPELINE_CONFIG_ROOT`` when set). The logic is
``pipeline/onboarding/``. Nothing is overwritten without ``--force``. Exit 0 written,
1 refused (one ``error: ...`` message on stderr).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml

from pipeline.config.registry import default_config_root
from pipeline.onboarding import OnboardingError, check_collisions, onboard


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("file", type=Path)
    parser.add_argument("--name", required=True, help="source name ([a-z0-9_]+)")
    parser.add_argument("--engine", choices=("polars", "spark"))
    parser.add_argument("--output", type=Path, help="default: <config root>/sources/<name>.yaml")
    parser.add_argument("--force", action="store_true", help="overwrite an existing file")
    args = parser.parse_args(argv)
    try:
        root = default_config_root()
        output = args.output or root / "sources" / f"{args.name}.yaml"
        draft = onboard(args.file, args.name, args.engine)
        if output.exists() and not args.force:
            raise OnboardingError(f"{output} existe déjà : FORCE=1 (--force) pour l'écraser")
        warnings = draft.warnings + check_collisions(draft.config, root, output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(draft.text, encoding="utf-8")
    except (ValueError, yaml.YAMLError, OSError) as exc:  # OnboardingError, ConfigError inclus
        print(f"error: {exc}", file=sys.stderr)
        return 1
    source, columns = draft.config["source"], draft.config["reader"].get("columns_type", {})
    print(f"{output} : format {source['format']}, moteur {source['engine']}, ", end="")
    print(f"motif {source['patterns'][0]}, {len(columns)} colonne(s) typée(s), ", end="")
    print(f"{len(draft.config['quality']['checks'])} contrôle(s) en warn")
    for warning in warnings:
        print(f"  à vérifier : {warning}")
    if any(c["type"] == "accepted_values" for c in draft.config["quality"]["checks"]):
        print("  à vérifier : les valeurs d'accepted_values viennent des données et seront")
        print("  commitées ; aucune ne doit être une donnée personnelle")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
