from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import *
from pyspark import SparkConf
from pyspark.sql import functions as fn
from pyspark.sql.functions import *
from pyspark.sql import types as tp
from pyspark.sql.types import *
from utilities.etlops.gluesparkjobutil import GlueSparkJobUtil
from datetime import datetime
from dateutil.relativedelta import *
import requests
import boto3
import os
import pandas as pd
import json
import csv
# import awswrangler as wr
from pyspark import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from io import StringIO, BytesIO
from typing import Optional, List
import openpyxl


# import com.crealytics.spark.excel.WorkbookReader


def main():
    ########################################################################################
    # Initialization
    job = GlueSparkJobUtil()
    spark = build_spark_session('isupply_modern_api_ingestion', use_dynamic_partitions=False)
    logger = job.logger

    ########################################################################################
    # Get job arguments
    global glue_db_raw
    global glue_db_consumption
    global glue_db_stage
    global s3_raw
    global s3_consumption
    global s3_transformed
    global s3_target_prefix
    global s3_csv_target_prefix
    global glue_db_transformed
    global s3_datascience_test

    glue_db_transformed = job.etl_job.job_args['glue_db_transformed']
    glue_db_consumption = job.etl_job.job_args['glue_db_consumption']
    glue_db_stage = job.etl_job.job_args['glue_db_stage']
    glue_db_raw = job.etl_job.job_args['glue_db_raw']
    s3_consumption = job.etl_job.job_args['s3_consumption']
    s3_raw = job.etl_job.job_args['s3_raw']
    s3_target_prefix = job.etl_job.job_args['s3_target_prefix']
    s3_datascience_test = job.etl_job.job_args['s3_datascience_test']

    ########################################################################################
    try:
        logger.info('Reading input tables from catalog.')
        pd.set_option('display.max_columns', None)

        # ### datascience bucket test, ice data load

        csv_path = f"s3://{s3_datascience_test}/supply/data/ICE/incremental/"
        df_ice = spark.read.csv(csv_path, header='true', inferSchema='true')
        print(df_ice.show(5))
        print(df_ice.count())
        df_ice.createOrReplaceTempView("df_ice_tbl")
        df_ice_added = spark.sql("""
        select * ,
          case when strip like 'Jan%' and strip not like '%/%' and strip not like '%-%' then '01'  
                when strip like 'Feb%' and strip not like '%/%' and strip not like '%-%' then '02' 
                when strip like 'Mar%' and strip not like '%/%' and strip not like '%-%' then '03' 
                when strip like 'Apr%' and strip not like '%/%' and strip not like '%-%' then '04' 
                when strip like 'May%' and strip not like '%/%' and strip not like '%-%' then '05'
                when strip like 'Jun%' and strip not like '%/%' and strip not like '%-%' then '06' 
                when strip like 'Jul%' and strip not like '%/%' and strip not like '%-%' then '07' 
                when strip like 'Aug%' and strip not like '%/%' and strip not like '%-%' then '08'
                when strip like 'Sep%' and strip not like '%/%' and strip not like '%-%' then '09' 
                when strip like 'Oct%' and strip not like '%/%' and strip not like '%-%' then '10' 
                when strip like 'Nov%' and strip not like '%/%' and strip not like '%-%' then '11'
                when strip like 'Dec%' and strip not like '%/%' and strip not like '%-%' then '12'  else null
                end as term_month ,
                case when strip like 'Jan%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )
                when strip like 'Feb%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  ) 
                when strip like 'Mar%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  ) 
                when strip like 'Apr%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )
                when strip like 'May%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )
                when strip like 'Jun%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )   
                when strip like 'Jul%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )  
                when strip like 'Aug%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  ) 
                when strip like 'Sep%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )  
                when strip like 'Oct%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )  
                when strip like 'Nov%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )
                when strip like 'Dec%' and strip not like '%/%' and strip not like '%-%' then concat('20',substring(strip, 4,2 )  )    else null
                end as term_year,
                substring(cast (deal_date as string),1,4) as deal_year ,
                substring(cast (deal_date as string),5,2) as deal_month,
                current_timestamp as etl_update_ts


        from df_ice_tbl

            """)
        # df_ice = df_ice.withColumn("etl_update_ts", fn.current_timestamp())
        output_table_name_ice = 'isupply_ice'
        write_df_to_s3(df=df_ice_added, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                       glue_db=glue_db_raw, table_name=output_table_name_ice,
                       partition_keys=["DEAL_DATE"], logger=logger,
                       write_mode='overwrite')

        # # ######excel read using function
        # # ##### oxi data load
        bucketname = s3_datascience_test
        prefix_oxi = 'supply/data/OXI/incremental/'
        df_oxi = read_incremental_excel_multiply_sheets(bucketname, prefix_oxi)
        df_oxi.columns = df_oxi.columns.str.replace(' ', '_').str.lower()
        print(df_oxi.count())
        print(df_oxi.head(5))
        spark_df_oxi = spark.createDataFrame(df_oxi)
        spark_df_oxi = spark_df_oxi.withColumn("transaction_date", fn.col('transaction_date').cast('timestamp'))
        spark_df_oxi_added = spark_df_oxi.withColumn("deal_year", year(fn.col('transaction_date'))) \
            .withColumn("deal_month", month(fn.col('transaction_date'))) \
            .withColumn("term_year", year(fn.col('trade_date'))) \
            .withColumn("term_month", month(fn.col('trade_date')))
        output_table_name_oxi = 'isupply_oxi'
        write_df_to_s3(df=spark_df_oxi_added, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                       glue_db=glue_db_raw, table_name=output_table_name_oxi,
                       partition_keys=["index_name"], logger=logger,
                       write_mode='overwrite')

        # # #### marex data load
        prefix_marex = 'supply/data/MAREX/'
        df_marex = read_incremental_excel(bucketname, prefix_marex)
        df_marex.columns = df_marex.columns.str.replace(' ', '_').str.replace('/', '_').str.replace('&',
                                                                                                    '_').str.replace(
            '___', '_').str.lower()
        print(df_marex.count())
        print(df_marex.head(5))
        df_schema = StructType([StructField("trade_id", StringType(), True) \
                                   , StructField('parent_trade_id', StringType(), True) \
                                   , StructField('type', StringType(), True) \
                                   , StructField('trade_time', TimestampType(), True) \
                                   , StructField('product', StringType(), True) \
                                   , StructField('period', StringType(), True) \
                                   , StructField('location', StringType(), True) \
                                   , StructField('pipeline', StringType(), True) \
                                   , StructField('index', StringType(), True) \
                                   , StructField('qty', StringType(), True) \
                                   , StructField('price', StringType(), True) \
                                   , StructField('buyer_company', StringType(), True) \
                                   , StructField('buyer_trader', StringType(), True) \
                                   , StructField('seller_company', StringType(), True) \
                                   , StructField('seller_trader', StringType(), True) \
                                   , StructField('delivery_start', DateType(), True) \
                                   , StructField('delivery_end', DateType(), True) \
                                   , StructField('buyer_affirmation', StringType(), True) \
                                   , StructField('seller_affirmation', StringType(), True) \
                                   , StructField('comment', StringType(), True) \
                                   , StructField('contract_by', StringType(), True) \
                                   , StructField('settlement_currency', StringType(), True) \
                                   , StructField('gtc', StringType(), True)

                                ])
        spark_df_marex = spark.createDataFrame(df_marex, schema=df_schema)
        # spark_df_marex =spark_df_marex.withColumn("etl_update_ts", fn.current_timestamp())
        # pattern = r'(?:.*)YEAR=(\d+).+?MONTH=(\d+).+?DAY_OF_MONTH=(\d+).+?HOUR=(\d+).+?MINUTE=(\d+).+?SECOND=(\d+).+'
        # spark_df_marex = spark_df_marex.withColumn('trade_time', fn.regexp_replace('trade_time', pattern, '$1-$2-$3 $4:$5:$6').cast('timestamp'))\
        #                                 .withColumn('delivery_start', fn.regexp_replace('delivery_start', pattern, '$1-$2-$3').cast('date'))\
        #                                 .withColumn('delivery_end', fn.regexp_replace('delivery_end', pattern, '$1-$2-$3').cast('date'))
        spark_df_marex.createOrReplaceTempView("df_marex_tbl")
        spark_df_marex_added = spark.sql("""
        select * , year(trade_time) as deal_year, month(trade_time) as deal_month, 
            case when length(period )=6 and period like 'Jan%' then '01' 
                when length(period )=6 and period like 'Feb%' then '02'
                when length(period )=6 and period like 'Mar%' then '03'
                when length(period )=6 and period like 'Apr%' then '04'
                when length(period )=6 and period like 'May%' then '05'
                when length(period )=6 and period like 'Jun%' then '06'
                when length(period )=6 and period like 'Jul%' then '07'
                when length(period )=6 and period like 'Aug%' then '08'
                when length(period )=6 and period like 'Sep%' then '09'
                when length(period )=6 and period like 'Oct%' then '10' 
                when length(period )=6 and period like 'Nov%' then '11'
                when length(period )=6 and period like 'Dec%' then '12'
                else null end as   term_month ,
                case when length(period )=6 and period like 'Jan%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Feb%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Mar%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Apr%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'May%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Jun%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Jul%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Aug%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Sep%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Oct%' then concat('20', substring(period,5,2)) 
                when length(period )=6 and period like 'Nov%' then concat('20', substring(period,5,2))
                when length(period )=6 and period like 'Dec%' then concat('20', substring(period,5,2))
                else null end as   term_year, 
                current_timestamp as etl_update_ts

        from df_marex_tbl



            """)

        spark_df_marex_added = spark_df_marex_added.drop_duplicates()
        output_table_name_marex = 'isupply_marex'
        write_df_to_s3(df=spark_df_marex_added, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                       glue_db=glue_db_raw, table_name=output_table_name_marex,
                       partition_keys=["period"], logger=logger,
                       write_mode='overwrite')

        ######################new added oxi monghly index
        # oxi monthly index:
        src_bucket = 'pki-datalake-datascience-test'
        prefix = 'supply/data/OXI/incremental/'
        s3 = boto3.resource('s3')
        s3_client = boto3.client('s3')
        bucket = s3.Bucket(src_bucket)
        keys = [obj.key for obj in bucket.objects.filter(Prefix=prefix)][1:]
        df = pd.DataFrame()
        ## loop all excel files
        for filepath in keys:
            obj = s3_client.get_object(Bucket=src_bucket, Key=filepath)
            data = obj['Body'].read()
            df_temp = pd.read_excel(BytesIO(data), engine='openpyxl')
            df_temp['trade_date'] = filepath
            df_temp['trade_date'] = df_temp['trade_date'].str.replace('supply/data/OXI/incremental/OXI_',
                                                                      '').str.replace('.xlsx', '')
            df_temp['trade_date'] = pd.to_datetime(df_temp['trade_date'], format='%Y%m',
                                                   errors='coerce') - pd.DateOffset(months=1)
            df = df.append(df_temp, ignore_index=True)
        df.columns = df.columns.str.replace(' ', '_').str.replace('/', '_').str.replace('(', '').str.replace(')',
                                                                                                             '').str.replace(
            '___', '_').str.lower()
        print(df.head())
        print(df.count())
        spark_df_oxi_index = spark.createDataFrame(df)
        spark_df_oxi_index = spark_df_oxi_index.withColumn("etl_update_ts", fn.current_timestamp())

        output_table_name_oxi = 'isupply_oxi_monthly_index'
        write_df_to_s3(df=spark_df_oxi_index, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                       glue_db=glue_db_raw, table_name=output_table_name_oxi,
                       partition_keys=["trade_date"], logger=logger,
                       write_mode='overwrite')

        ######## OX candaian crude oil settles ingestion:
        src_bucket = 'pki-datalake-datascience-test'
        filepath = 'supply/data/OXI/daily_settles/OX Canadian Crude Oil Settles.xlsx'
        s3 = boto3.resource('s3')
        s3_client = boto3.client('s3')
        obj = s3_client.get_object(Bucket=src_bucket, Key=filepath)
        print("object=", obj)
        print(obj['Body'])
        data = obj['Body'].read()
        df_ox_settles = pd.read_excel(BytesIO(data))
        df_ox_settles.columns = df_ox_settles.columns.str.replace(' ', '_').str.replace('/', '_').str.replace('-',
                                                                                                              '_').str.replace(
            '(', '').str.replace(')', '').str.replace('___', '_').str.replace('__', '_').str.lower()
        print(df_ox_settles.head())
        print(df_ox_settles.count())
        spark_df_ox_settles = spark.createDataFrame(df_ox_settles)
        spark_df_ox_settles = spark_df_ox_settles.withColumn("etl_update_ts", fn.current_timestamp())

        output_table_name_oxi = 'isupply_oxi_canadian_crude_oil_settles'
        write_df_to_s3(df=spark_df_ox_settles, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                       glue_db=glue_db_raw, table_name=output_table_name_oxi,
                       logger=logger,
                       write_mode='overwrite')
        ########################################
        # works
        # src_bucket ='pki-datalake-datascience-test'
        # filepath='supply/data/OXI/incremental/OXI_202101.xlsx'
        # s3 = boto3.resource('s3')
        # s3_client = boto3.client('s3')

        # obj = s3_client.get_object(Bucket=src_bucket, Key=filepath)
        # print("object=", obj)
        # print(obj['Body'])
        # data = obj['Body'].read()

        # wb = openpyxl.load_workbook(BytesIO(data))
        # sheet_names = wb.get_sheet_names()
        # print(sheet_names)
        # sheet_excluded=['Monthly Indices', 'Daily Indices', 'M3 Totals', 'Trade Totals']

        # actual_sheets = [s for s in sheet_names if s not in sheet_excluded]
        # df_all = pd.DataFrame()
        # for sheet in actual_sheets:
        #     df = pd.read_excel(BytesIO(data), sheet_name = sheet)
        #     df_all = df_all.append(df, ignore_index=True)

        # print(df_all.head(10))
        # print(df_all.count())

        ########################

        job.exit_success()
        return 0

    except Exception as e:
        job.exit_error(ex=e)
        raise Exception("FAILED")


def build_spark_session(application_name: str, master: str = 'yarn', use_dynamic_partitions: bool = True,
                        session_time_zone: str = 'UTC', job_parallelism: Optional[int] = None,
                        job_shuffle_partitions: Optional[int] = None) -> SparkSession:
    """Build and return a SparkSession

    :param session_time_zone: Time Zone to be sued in the Spark session
    :param use_dynamic_partitions: enable dynamic partitions overwrite mode
    :param application_name: name of the spark application
    :param master: URI of the master
    :param job_parallelism: default number of partitions in RDDs returned by transformations like join
    :param job_shuffle_partitions: umber of partitions that are used when shuffling data for joins or aggregations
    :returns SparkSession:
    """
    conf: SparkConf = SparkConf() \
        .setAppName(application_name) \
        .setMaster(master)
    conf.set("spark.sql.session.timeZone", session_time_zone)
    if job_parallelism:
        conf.set('spark.default.parallelism', str(job_parallelism))
    if job_shuffle_partitions:
        conf.set('spark.sql.shuffle.partitions', str(job_shuffle_partitions))
    if use_dynamic_partitions:
        conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return SparkSession.builder.config(conf=conf).enableHiveSupport().getOrCreate()


def write_df_to_s3(df, glue_db, table_name, s3_prefix, s3_bucket, logger, partition_keys=None, write_mode="overwrite"):
    target_path = f"s3://{s3_bucket}/{s3_prefix}/{table_name}/"
    logger.info(f"Write Data - {table_name} to bucket: {s3_bucket} at target path: {target_path} ======")

    df.cache()
    cnt = df.count()
    logger.info(f"Write Data - Number of records to be written: {cnt} ======")

    try:
        if partition_keys:
            df \
                .write \
                .mode(write_mode) \
                .option("path", target_path) \
                .option("maxRecordsPerFile", 500000) \
                .option("partitionOverwriteMode", "dynamic") \
                .saveAsTable(name=f"{glue_db}.{table_name}", path=target_path, format="parquet", mode=write_mode,
                             partitionBy=partition_keys)
        else:
            df \
                .write \
                .mode(write_mode) \
                .option("path", target_path) \
                .option("maxRecordsPerFile", 500000) \
                .option("partitionOverwriteMode", "dynamic") \
                .saveAsTable(name=f"{glue_db}.{table_name}", format="parquet", mode=write_mode)

        logger.info(f"Write Data - Done witting: {cnt} records ======")


    except Exception as ex:
        logger.error(f"Write Data - Error in writing table {table_name} ======")
        logger.error(f"Write Data - Error : {str(ex)} ======")
        raise NameError("Unable to write DataFrame to S3.")


def read_incremental_excel(bucketname, prefix):
    spark = build_spark_session('isupply_modern_api_ingestion', use_dynamic_partitions=False)
    s3 = boto3.resource('s3')
    s3_client = boto3.client('s3')
    bucket = s3.Bucket(bucketname)
    keys = [obj.key for obj in bucket.objects.filter(Prefix=prefix)][1:]

    df = pd.DataFrame()
    ## loop all excel files
    for filepath in keys:
        obj = s3_client.get_object(Bucket=bucketname, Key=filepath)
        data = obj['Body'].read()
        df_temp = pd.read_excel(BytesIO(data))
        df = df.append(df_temp, ignore_index=True)
    return df


def read_incremental_excel_multiply_sheets(bucketname, prefix):
    spark = build_spark_session('isupply_modern_api_ingestion', use_dynamic_partitions=False)
    s3 = boto3.resource('s3')
    s3_client = boto3.client('s3')
    bucket = s3.Bucket(bucketname)
    keys = [obj.key for obj in bucket.objects.filter(Prefix=prefix)][1:]

    df = pd.DataFrame()
    ## loop all excel files
    for filepath in keys:
        obj = s3_client.get_object(Bucket=bucketname, Key=filepath)
        data = obj['Body'].read()
        wb = openpyxl.load_workbook(BytesIO(data))
        sheet_names = wb.get_sheet_names()
        # print(sheet_names)
        sheet_excluded = ['Monthly Indices', 'Daily Indices', 'M3 Totals', 'Trade Totals']

        actual_sheets = [s for s in sheet_names if s not in sheet_excluded]
        df_sheet = pd.DataFrame()
        for sheet in actual_sheets:
            df_temp = pd.read_excel(BytesIO(data), sheet_name=sheet)
            df_sheet = df_sheet.append(df_temp, ignore_index=True)

        df_sheet['trade_date'] = filepath
        df_sheet['trade_date'] = df_sheet['trade_date'].str.replace('supply/data/OXI/incremental/OXI_', '').str.replace(
            '.xlsx', '')
        df_sheet['trade_date'] = pd.to_datetime(df_sheet['trade_date'], format='%Y%m', errors='coerce')
        df = df.append(df_sheet, ignore_index=True)
    return df


# Run the main function
main()
