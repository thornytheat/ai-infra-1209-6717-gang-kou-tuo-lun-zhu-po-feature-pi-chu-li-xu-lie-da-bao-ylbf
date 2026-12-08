"""Multi-generation tug feature contract bridge (v1 <-> v2 <-> v3) with config_hash caching."""

from port_tug_feats.tug_schema_adapt.contracts import (
    SUPPORTED_SCHEMAS,
    AdaptedFeatureVector,
    RawTugObservation,
    SchemaBridgeAudit,
)
from port_tug_feats.tug_schema_adapt.service import TugSchemaAdaptService

__all__ = [
    "AdaptedFeatureVector",
    "RawTugObservation",
    "SUPPORTED_SCHEMAS",
    "SchemaBridgeAudit",
    "TugSchemaAdaptService",
]
