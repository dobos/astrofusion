from dataclasses import dataclass

@dataclass
class TableDefinition:
    name: str
    format: str
    options: object