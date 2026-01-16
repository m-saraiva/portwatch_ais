"""
based on: https://github.com/datasciencecampus/UNGP-AIS-ETL/blob/feature/StructuredStreaming/spark_etl_bench/src/utils.py 
Extended and adapted for Portwatch use case.
The functions are designed to run seamlessly via SPOT remote connection or directly via UNGP SPOT console.
"""

from functools import wraps
from datetime import datetime
from typing import List, Dict, Optional

import h3.api.numpy_int as h3int
import pandas as pd

import pyspark.sql as spark_sql
import pyspark.sql.connect as spark_connect_sql

# While pyspark.sql has a window submodule, pyspark.sql.connect does not directly include it in the same way
import pyspark.sql.connect.window as spark_connect_window  

from ocean_spark_connect.ocean_spark_session import OceanSparkSession

def spark_context_aware(func):
    """
        Decorator to inject the appropriate spark sql module based on the Spark context.
    """
    @wraps(func)
    def wrapper(spark, *args, **kwargs):
        if isinstance(spark, OceanSparkSession):  # Spark Connect
            kwargs['sql_module'] = spark_connect_sql
            kwargs['window_module'] = spark_connect_window
            kwargs['save_engine'] = 'spark'
            #print(f"Using Spark Connect modules for {func.__name__}")
        else:  # Regular Spark
            kwargs['sql_module'] = spark_sql
            kwargs['window_module'] = spark_sql.window
            kwargs['save_engine'] = 'pandas'
            #print(f"Using Spark modules for {func.__name__}")
        return func(spark, *args, **kwargs)
    return wrapper


@spark_context_aware
def apply_small_filter(
    spark,
    ais_df,
    filter_criteria,
    column_filter,
    *,
    sql_module,
    window_module,
    **kwargs
):
    """
        A wrapper function on broadcast-join. This is efficient for small list.
        
        Parameters
        ----------
        spark: SparkSession
        
        ais_df: Spark DataFrame
            The dataframe should contain 'column_filter' column
        
        filter_values: Pandas DataFrame or List
            If List - list of values for the filter
            If Pandas Dataframe, should contain 'column_filter' column. Other columns will be included
            in the output.
            
        column_filter: str
            name of column to apply the filter
            
        Returns
        -------
        Spark dataframe with filter applied
    
    """    
    if column_filter not in ais_df.columns:
        raise Exception("column_filter should be in ais_df columns")
    
    if type(filter_criteria) is list:
        matrix = [[i] for i in filter_criteria]
        df_filter = spark.createDataFrame(matrix, schema=[column_filter])
        
    elif isinstance(filter_criteria, pd.DataFrame):
        if column_filter in filter_criteria.columns:
            df_filter = spark.createDataFrame(filter_criteria)
        else:
            raise Exception("filter criteria dataframe should have column_filter")
                
    filtered_ais_df = ais_df.join(sql_module.functions.broadcast(df_filter), on=column_filter)

    return filtered_ais_df


@spark_context_aware
def apply_window(
    spark,
    ais_df,
    window_keys,
    window_order_column,
    *, 
    sql_module,
    window_module,
    **kwargs
):
    """
        Reduces the AIS dataframe by applying a window function to get the first record for each group defined by window_keys.
        
        Parameters
        ----------
        ais_df: Spark DataFrame
            The AIS dataframe to reduce.
            
        window_keys: list of str
            The list of columns to group by.
            
        order_column: str, default "dt_pos_utc"
            The column to order by within each group.
            
        Returns
        -------
        Spark DataFrame with reduced records.
    """

    ais_df = ais_df.withColumn("date", sql_module.functions.to_date(sql_module.functions.col('dt_pos_utc'))) \
                   .withColumn("hour", sql_module.functions.hour(sql_module.functions.col('dt_pos_utc')))

    w = window_module.Window.partitionBy(window_keys).orderBy(sql_module.functions.col(window_order_column))
    
    windowed_df = ais_df.withColumn("row", sql_module.functions.row_number().over(w)) \
                        .filter(sql_module.functions.col("row") == 1).drop("row")
    
    return windowed_df

@spark_context_aware
def apply_date_filter(
        spark, 
        ais_df,
        start_date: str,
        end_date: str,
        date_column: str,
        *,
        sql_module,
        window_module,
        **kwargs
):   
    """
        Filters the AIS dataframe to include only records within the specified date range.
        
        Parameters
        ----------
        ais_df: Spark DataFrame
            The AIS dataframe to filter.
        
        start_date: datetime
            The start date of the range.
            
        end_date: datetime
            The end date of the range. Inclusive.
            
        date_column: str, default "dt_pos_utc"
            The column to filter by.
            
        Returns
        -------
        Spark DataFrame containing only records within the specified date range.
    """
    
    start_date = pd.to_datetime(start_date).strftime("%Y-%m-%d")
    new_end_date = pd.to_datetime(end_date) + pd.Timedelta(days=1) # Include the full end date in the range
    new_end_date = new_end_date.strftime("%Y-%m-%d")
    
    return ais_df.filter(
        (sql_module.functions.col(date_column) >= start_date) & (sql_module.functions.col(date_column) < new_end_date))



def get_ais(
    spark,
    start_date: datetime,
    end_date: datetime = None,
    basepath: str = None,
    h3_list: Optional[List[int]] = None,
    h3_to_portid_map: Optional[Dict[int, str]] = None,
    mmsi_list: Optional[List[int]] = None,
    vessel_type_list: Optional[List[int]] = None,
    columns: Optional[List[str]] = ["*"],
    window_keys: Optional[List[str]] = None,
    window_order_column: str = "dt_pos_utc",
    **kwargs
):
    """
        A wrapper function to apply filters on the AIS data.

        Parameters
        ----------
        spark: SparkSession

        start_date: datetime
            the start date filter to apply. if not provided, date_list should be provided.

        end_date: datetime
            the end date filter to apply. To filter a single date, use end_date equal to start_date

        basepath: str
            the S3 path to the AIS parquet data (required). The path should end with a slash
            and contain partitions in format year=YYYY/month=MM/day=DD/

        h3_list: list of int, default None
            h3 indices must be in int format and must have the same resolution. 
            if None then it is not applied. 
            
        mmsi_list: list of int, default None
            the list of mmsi filter to apply. if None, then it is not applied

        vessel_type_list: list of str, default None
            the list of vessel types to filter. if None, then it is not applied.
            
        columns: list of str, default ["*"]
            the list of columns to retain. if not supplied, all columns are returned
            Note that the columns must be in the AIS dataframe.
            This is useful to reduce the size of the dataframe and improve performance.
            
        Returns
        -------
        Spark dataframe with the filters applied. 
        
        Notes
        -----
        If multiple filters are provided, the most restrictive filters are applied. 
    
    """
    if basepath is None:
        raise ValueError("basepath is required. Provide the S3 path to the AIS data.")

    if end_date is None:
        end_date = start_date
    dates = pd.date_range(start_date, end_date)
    paths = [basepath+"year=" +str(x.year) + "/month="+ str(x.month).zfill(2) + "/day="+ str(x.day).zfill(2) for x in dates]
    
    filtered_ais_df = spark.read.parquet(*paths)
        
    #Apply mmsi filter
    if mmsi_list is not None:
        filtered_ais_df = apply_small_filter(
            spark,
            filtered_ais_df,
            mmsi_list,
            "mmsi"
        )

    #Apply vessel_type filter
    if vessel_type_list is not None:
        filtered_ais_df = apply_small_filter(
            spark,
            filtered_ais_df,
            vessel_type_list,
            "vessel_type"
        )
        
    # apply h3 filter
    if h3_list is not None:
        unique_h3_res = list(set([h3int.h3_get_resolution(x) for x in h3_list]))
        if len(unique_h3_res) != 1:
            raise Exception("h3_list should contain h3 indices with the same resolution.")
        
        filtered_ais_df = apply_small_filter(
            spark,
            filtered_ais_df,
            h3_list,
            f"H3_int_index_{unique_h3_res[0]}"
        )

    # apply h3 filter as a DataFrame with portid attached
    if h3_to_portid_map is not None:
        #print("Applying h3_to_portid_map filter")
        unique_h3_res = list(set([h3int.h3_get_resolution(x) for x in h3_to_portid_map.keys()]))
        if len(unique_h3_res) != 1:
            raise Exception("h3_list should contain h3 indices with the same resolution.")
        
        # Convert the h3_to_portid_map to a pandas DataFrame
        h3_to_portid_df = pd.DataFrame(list(h3_to_portid_map.items()), 
                                       columns=[f"H3_int_index_{unique_h3_res[0]}", 'portid'])
        filtered_ais_df = apply_small_filter(
            spark,
            filtered_ais_df,
            h3_to_portid_df,
            f"H3_int_index_{unique_h3_res[0]}"
        )
        columns = [*columns, "portid"]

    #apply column filter
    filtered_ais_df = filtered_ais_df.select(columns)

    #Apply window function if window_keys are provided
    if window_keys is not None:
        filtered_ais_df = apply_window(
            spark,
            filtered_ais_df,
            window_keys,
            window_order_column
        )

    # Cleanup reacords outside the date range
    filtered_ais_df = filtered_ais_df.withColumn("dtg", filtered_ais_df["dt_pos_utc"])
    filtered_ais_df = apply_date_filter(
        spark,
        filtered_ais_df,
        start_date,
        end_date,
        "dtg"
    )
     
    return filtered_ais_df


