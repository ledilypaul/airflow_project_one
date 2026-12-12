"""Types neutres en Polars et conversion depuis le texte d'un CSV (P5-7).

Les règles vivent dans `pipeline/schema/convert.py` depuis P5-9 : l'observation
du schéma (commune aux deux moteurs) juge la convertibilité d'une valeur avec
les mêmes règles que la lecture Polars, et le job Spark ne doit pas importer
`pipeline/engine/polars`.
"""

from pipeline.schema.convert import from_text, polars_type

__all__ = ["from_text", "polars_type"]
