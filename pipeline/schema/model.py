"""Le schéma d'un fichier, sans moteur ni bibliothèque de données (P5-9)."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    name: str
    # Type neutre (csv : inféré ; sinon celui du fichier, ou le nom du type
    # Arrow/Polars s'il n'a pas d'équivalent neutre).
    type: str
    # Types neutres où au moins une valeur non vide de l'échantillon se
    # convertit ; None quand il n'y a pas d'échantillon (parquet, xlsx).
    convertible: frozenset[str] | None = None
    non_empty: int = 0


@dataclass(frozen=True)
class Schema:
    columns: tuple[Column, ...]

    @property
    def names(self) -> list[str]:
        return [c.name for c in self.columns]

    def to_json(self) -> dict:
        """Ce que `file_list.observed_schema` garde : de quoi comparer le fichier suivant."""
        return {"columns": [{"name": c.name, "type": c.type} for c in self.columns]}

    @classmethod
    def from_json(cls, data: dict) -> "Schema":
        return cls(tuple(Column(c["name"], c["type"]) for c in data["columns"]))
