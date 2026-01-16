# Extraction Settings 

AIS_COLUMNS = ["mmsi", "imo", "vessel_name", "latitude", "longitude", "vessel_type", 
               "length", "width", "draught", 
               "dt_pos_utc",  "H3_int_index_8", "H3_int_index_9"] 

PORTS_WINDOW_KEYS = ["mmsi", "imo", "vessel_name", "date", "hour"]
PORTS_WINDOW_ORDER_COLUMN = "dt_pos_utc"
PORTS_HEX_RESOLUTION = 9

CHOKEPOINTS_WINDOW_KEYS = ["mmsi", "imo", "vessel_name", "date"]
CHOKEPOINTS_WINDOW_ORDER_COLUMN = "dt_pos_utc"
CHOKEPOINTS_HEX_RESOLUTION = 8


def get_ports_configs():
    """
    Returns the configuration for ports data extraction.
    
    Returns:
        dict: A dictionary containing the configuration parameters.
    """
    return {
        "data_for": "ports",
        "columns": AIS_COLUMNS,
        "window_keys": PORTS_WINDOW_KEYS,
        "window_order_column": PORTS_WINDOW_ORDER_COLUMN,
        "h3_resolution": PORTS_HEX_RESOLUTION,
    }

def get_chokepoints_configs():
    """
    Returns the configuration for chokepoints data extraction.
    
    Returns:
        dict: A dictionary containing the configuration parameters.
    """
    return {
        "data_for": "chokepoints",
        "columns": AIS_COLUMNS,
        "window_keys": CHOKEPOINTS_WINDOW_KEYS,
        "window_order_column": CHOKEPOINTS_WINDOW_ORDER_COLUMN,
        "h3_resolution": CHOKEPOINTS_HEX_RESOLUTION,
    }



