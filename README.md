# portwatch_ais

AIS data extraction package for Ocean Spark.

## Setup

```bash
git clone https://github.com/your-org/portwatch_ais.git
cd portwatch_ais
pip install -e .
```

Get `config_private.py` from your team lead and place it in the repo root.

## Usage

```python
from config_private import SPOT_TOKEN, CLUSTER_ID, ACCT_ID, AIS_BASEPATH
from portwatch_ais import SpotConnectProd, get_ais
from datetime import datetime

# Connect
spot = SpotConnectProd(token=SPOT_TOKEN, cluster_id=CLUSTER_ID, acct_id=ACCT_ID)
spot.submit()
spot.wait_til_running()
spark = spot.spark_session()

# Extract data
ais_df = get_ais(
    spark,
    start_date=datetime(2024, 1, 1),
    basepath=AIS_BASEPATH
)
ais_df.show(10)

# Clean up (always do this!)
spot.delete()
```

## Filtering Options

```python
# By MMSI
ais_df = get_ais(spark, start_date=datetime(2024, 1, 1), basepath=AIS_BASEPATH,
                 mmsi_list=[123456789])

# By vessel type
ais_df = get_ais(spark, start_date=datetime(2024, 1, 1), basepath=AIS_BASEPATH,
                 vessel_type_list=[70, 71, 72])

# By date range
ais_df = get_ais(spark, start_date=datetime(2024, 1, 1), end_date=datetime(2024, 1, 7),
                 basepath=AIS_BASEPATH)
```
