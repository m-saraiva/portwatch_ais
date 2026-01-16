# Private Configuration for portwatch_ais
# Copy this file to config_private.py and fill in the values
# DO NOT commit config_private.py to version control!

# SPOT Ocean Spark Credentials
SPOT_TOKEN = "your-spot-api-token"
CLUSTER_ID = "osc-XXXXXXXX"
ACCT_ID = "act-XXXXXXXX"

# Spark Config Templates
CONFIG_NAME_PROD = "spark-connect-imf"
CONFIG_NAME_DEV = "spark-connect-dev"

# S3 Data Paths
AIS_BASEPATH = "s3a://your-bucket/path/to/ais/data/"

# Usage Example:
# from config_private import SPOT_TOKEN, CLUSTER_ID, ACCT_ID, AIS_BASEPATH
# from portwatch_ais import SpotConnectProd, get_ais
# from datetime import datetime
#
# spot = SpotConnectProd(token=SPOT_TOKEN, cluster_id=CLUSTER_ID, acct_id=ACCT_ID)
# spot.submit()
# spot.wait_til_running()
# spark = spot.spark_session()
#
# ais_df = get_ais(spark, start_date=datetime(2024, 1, 1), basepath=AIS_BASEPATH)
