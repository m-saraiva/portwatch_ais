"""
portwatch_ais - Standalone AIS data extraction package for Ocean Spark.
"""
from .get_ais import get_ais, apply_small_filter, apply_window, apply_date_filter
from .spot_api import spot_connect as SpotConnectProd
from .spot_connect_dev import spot_connect as SpotConnectDev
from .config import (
    AIS_COLUMNS,
    PORTS_WINDOW_KEYS,
    PORTS_WINDOW_ORDER_COLUMN,
    PORTS_HEX_RESOLUTION,
    CHOKEPOINTS_WINDOW_KEYS,
    CHOKEPOINTS_WINDOW_ORDER_COLUMN,
    CHOKEPOINTS_HEX_RESOLUTION,
    get_ports_configs,
    get_chokepoints_configs,
)

__version__ = "0.1.0"

__all__ = [
    # Core extraction
    "get_ais",
    "apply_small_filter",
    "apply_window",
    "apply_date_filter",
    # SPOT connectors
    "SpotConnectProd",
    "SpotConnectDev",
    # Configuration
    "AIS_COLUMNS",
    "PORTS_WINDOW_KEYS",
    "PORTS_WINDOW_ORDER_COLUMN",
    "PORTS_HEX_RESOLUTION",
    "CHOKEPOINTS_WINDOW_KEYS",
    "CHOKEPOINTS_WINDOW_ORDER_COLUMN",
    "CHOKEPOINTS_HEX_RESOLUTION",
    "get_ports_configs",
    "get_chokepoints_configs",
]
