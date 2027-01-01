"""Phase 0 contract, corpus, and independent reference oracle.

The package intentionally stays independent of the legacy SQLite/FTS search
implementation. It is the semantic/test seam for later production phases.
"""

from .contract import (
    Availability,
    CityClause,
    ContractError,
    Corpus,
    ExactClause,
    FieldSpec,
    FieldValue,
    ImportBundle,
    Presence,
    PrefixClause,
    QueryPlan,
    QueryRequest,
    Record,
    SchemaView,
    SearchMode,
    SearchResponse,
    SearchResult,
    TextClause,
    YearClause,
)
from .corpus import load_corpus
from .oracle import ReferenceOracle
from .planner import QueryPlanner

__all__ = [
    "Availability",
    "CityClause",
    "ContractError",
    "Corpus",
    "ExactClause",
    "FieldSpec",
    "FieldValue",
    "ImportBundle",
    "Presence",
    "PrefixClause",
    "QueryPlan",
    "QueryPlanner",
    "QueryRequest",
    "Record",
    "ReferenceOracle",
    "SchemaView",
    "SearchMode",
    "SearchResponse",
    "SearchResult",
    "TextClause",
    "YearClause",
    "load_corpus",
]
