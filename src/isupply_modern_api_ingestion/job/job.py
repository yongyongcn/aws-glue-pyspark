from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import *
from pyspark import SparkConf
from pyspark.sql import functions as fn
from pyspark.sql.functions import *
from utilities.etlops.gluesparkjobutil import GlueSparkJobUtil
from datetime import datetime
from dateutil.relativedelta import *
import requests
import boto3
import pandas as pd
import json
import csv
# import awswrangler as wr
from pyspark import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from io import StringIO
from typing import Optional, List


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

    glue_db_transformed = job.etl_job.job_args['glue_db_transformed']
    glue_db_consumption = job.etl_job.job_args['glue_db_consumption']
    glue_db_stage = job.etl_job.job_args['glue_db_stage']
    glue_db_raw = job.etl_job.job_args['glue_db_raw']
    s3_consumption = job.etl_job.job_args['s3_consumption']
    s3_raw = job.etl_job.job_args['s3_raw']
    s3_target_prefix = job.etl_job.job_args['s3_target_prefix']
    num_of_years_of_history = int(job.etl_job.job_args['num_of_years_of_history'])

    ########################################################################################
    try:
        logger.info('Reading input tables from catalog.')
        isupply_modern_canadian_averages_historical = spark.read.table(f'{glue_db_raw}.isupply_modern_canadian_averages_historical')
        # isupply_modern_settlements = spark.read.table(f'{glue_db_raw}.isupply_modern_settlements')
        isupply_modern_settlements_historical = spark.read.table(f'{glue_db_raw}.isupply_modern_settlements_historical')
        
        output_table_name_history_avg ='isupply_modern_canadian_averages_historical'
        canadian_averages(transformed_db=glue_db_transformed, stage_db=glue_db_stage,
                                        raw_db=glue_db_raw,
                                        spark=job.spark_session, logger=job.logger, job=job)

        df_avg  = spark.read.table(f'{glue_db_raw}.isupply_modern_canadian_averages')
        write_df_to_s3(df=df_avg, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                  glue_db=glue_db_raw, table_name=output_table_name_history_avg,
                  partition_keys=["term"], logger=logger,
                  write_mode='overwrite') 
        logger.info("Build canadianAverages file")
        
        settlements(transformed_db=glue_db_transformed, stage_db=glue_db_stage,
                                        raw_db=glue_db_raw,
                                        spark=job.spark_session, logger=job.logger, job=job)
        
        output_table_name_history_settlement ='isupply_modern_settlements_historical'
        df_settlement  = spark.read.table(f'{glue_db_raw}.isupply_modern_settlements')
        write_df_to_s3(df=df_settlement, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
                  glue_db=glue_db_raw, table_name=output_table_name_history_settlement,
                  partition_keys=["settlement_date"], logger=logger,
                  write_mode='overwrite')            
        
        logger.info("Build settlements file")
        
        job.exit_success()
        return 0
    
    except Exception as e:
        job.exit_error(ex=e)
        raise Exception("FAILED")      
        
def canadian_averages(spark, logger, stage_db, raw_db, transformed_db, job):
    
    isupply_modern_canadian_averages_historical  = spark.read.table(f'{glue_db_raw}.isupply_modern_canadian_averages_historical')
    
    start_date_url = str(pd.to_datetime(datetime.now() - relativedelta(months=+4)).date() )[:7] 
    end_date_url = str(pd.to_datetime(datetime.now() + relativedelta(months=+2) ).date() )[:7] 
    print(end_date_url)
    base_url='https://app.modcom.inc/api/integration/'
    
    url_endpoint=[f"canadianAverages/v1?startTerm={start_date_url}&endTerm={end_date_url}","modern_canadian_averages/modern_canadian_averages.csv"]
    params={'api_key':'datalake'}
    headers = {'Authorization':'Basic OGYyNWM3MWUtMGZjMC00OGEzLTkzYWUtMWNiODRmMmJhZDliOjE1ODFFNTM0RjI0OTI5MTg4QTY2ODM2MjcyOEUxQTc5Qjc1Nzg1OUE='}
    req = requests.PreparedRequest()
    url=f"{base_url}{url_endpoint[0]}"
     
    req.prepare_url(url, params)
    url = req.url
    r = requests.request("GET", url, headers=headers )
    print("status_code", r.status_code)
    if r.status_code != 200:
        print("fail to call", r.text)
        return
        # continue
    
    # https://stackoverflow.com/questions/22604564/create-pandas-dataframe-from-a-string
     
     
    df = pd.read_csv(StringIO(r.text), sep=",")
    df.columns = df.columns.str.replace(' ', '_').str.replace('/', '_').str.replace('#','')
     
    spark_df=spark.createDataFrame(df) 
     
    print(spark_df.count())
    isupply_modern_canadian_averages_historical = isupply_modern_canadian_averages_historical \
            .select(
               fn.col('product'),
               fn.col('price_basis'),
               fn.col('type'),
               fn.col('term'),
               fn.col('start_date'),
               fn.col('end_date'),
               fn.col('_trades'),
               fn.col('bbls_day'),
               fn.col('bbls_month'),
               fn.col('m3_month'),
               fn.col('average_price')
                )
    final_df= spark_df \
            .union(isupply_modern_canadian_averages_historical)
    print(final_df.count())
    final_df_avg=final_df.dropDuplicates()  
    final_df_avg = final_df_avg.withColumn("deal_year", fn.col('start_date').substr(1, 4)) \
                                .withColumn("deal_month", fn.col('start_date').substr(6, 2)) \
                                .withColumn("term_year", fn.concat(fn.lit("20"),fn.col('term').substr(5, 2)) )\
                                .withColumn("term_month",  from_unixtime(unix_timestamp(fn.col('term').substr(1, 3),'MMM'),'MM'))   \
                                .withColumn("etl_update_ts", fn.current_timestamp()) 
    

    # final_df_avg = final_df_avg.withColumn("etl_update_ts", fn.current_timestamp()) 
    
    output_table_name = 'isupply_modern_canadian_averages' 
    # output_table_name_history ='isupply_modern_canadian_averages_historical'
    logger.info(f'Write result table {output_table_name} to bucket: {s3_raw}')

    write_df_to_s3(df=final_df_avg, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
              glue_db=glue_db_raw, table_name=output_table_name,
              partition_keys=["term"], logger=logger,
              write_mode='overwrite') 



def settlements(spark, logger, stage_db, raw_db, transformed_db, job):
    isupply_modern_settlements_historical = spark.read.table(f'{glue_db_raw}.isupply_modern_settlements_historical')
    settle_date= str(pd.to_datetime(datetime.now() - relativedelta(months=+6)).date() )
 
    base_url='https://app.modcom.inc/api/integration/'

    url_endpoint= [f"settlements/v1?startDate={settle_date}","modern_settlements/modern_settlements.csv"]

                   
    params={'api_key':'datalake'}
    headers = {'Authorization':'Basic OGYyNWM3MWUtMGZjMC00OGEzLTkzYWUtMWNiODRmMmJhZDliOjE1ODFFNTM0RjI0OTI5MTg4QTY2ODM2MjcyOEUxQTc5Qjc1Nzg1OUE='}
    req = requests.PreparedRequest()
 
    url=f"{base_url}{url_endpoint[0]}"
     
    req.prepare_url(url, params)
    url = req.url
    r = requests.request("GET", url, headers=headers )
    print("status_code", r.status_code)
    if r.status_code != 200:
        print("fail to call", r.text)
        return
        # continue
             
    df = pd.read_csv(StringIO(r.text), sep=",")
    df.columns = df.columns.str.replace(' ', '_').str.replace('/', '_')
     
    spark_df=spark.createDataFrame(df) 
     
    print(spark_df.count())
    
    
    isupply_modern_settlements_historical =isupply_modern_settlements_historical \
        .select(
            fn.col('settlement_date'),
            fn.col('product'),
            fn.col('location'),
            fn.col('pipeline_terminal'),
            fn.col('price_basis'),
            fn.col('term'),
            fn.col('term_start'),
            fn.col('term_end'),
            fn.col('price')
           
            )
    final_df= spark_df \
            .union(isupply_modern_settlements_historical)
    print(final_df.count())
    final_df_settlement=final_df.dropDuplicates()

    final_df_settlement = final_df_settlement.withColumn("etl_update_ts", fn.current_timestamp()) 
    final_df_settlement = final_df_settlement \
            .select (
                fn.col('settlement_date'),
                fn.col('product'),
                fn.col('location'),
                fn.col('pipeline_terminal'),
                fn.col('price_basis'),
                fn.col('term'),
                fn.col('term_start'),
                fn.col('term_end'),
                fn.col('price'),
                fn.col('etl_update_ts')
                )
    print(final_df_settlement.show(5))
 
    output_table_name = 'isupply_modern_settlements' 
    # output_table_name_history ='isupply_modern_settlements_historical'
    logger.info(f'Write result table {output_table_name} to bucket: {s3_raw}')

    write_df_to_s3(df=final_df_settlement, s3_bucket=s3_raw, s3_prefix=s3_target_prefix,
              glue_db=glue_db_raw, table_name=output_table_name,
              partition_keys=["settlement_date"], logger=logger,
              write_mode='overwrite')

            

        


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
                .saveAsTable(name=f"{glue_db}.{table_name}", format="parquet", mode=write_mode,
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

# Run the main function
main()    
