import os

from time import time

from pyspark import SparkContext
from pyspark.sql import SparkSession 
from pyspark.sql.types import FloatType
from pyspark.sql.functions import split, col, count, lit, regexp_extract , expr , explode, avg,row_number,size,round
from pyspark.sql.types import FloatType
from pyspark.sql.window import Window

# Creazione della sessione Spark
sc = SparkContext.getOrCreate()
spark = SparkSession(sc)

entry_point = 'hdfs:///user/amircoli/BDAchallenge2324'  # Dove si trova il dataset
save_point = '/home/amircoli/Scrivania/BDA/spark2425/results/gruppo_6'  # Dove salviamo i risultati

def readCsv():

    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    list_years = fs.listStatus(spark._jvm.org.apache.hadoop.fs.Path(entry_point))
    years = [year.getPath().getName() for year in list_years]
    
    dataframes = []

    for year in years:
        pathYear = entry_point + '/' + year
        list_station = fs.listStatus(spark._jvm.org.apache.hadoop.fs.Path(pathYear))
        stations = [station.getPath().getName() for station in list_station]

        for station in stations:
            pathStation = pathYear + '/' + station
            dataframe = spark.read.csv(pathStation, header=True) \
                                    .withColumn('year', split(col('_metadata.file_path'), '/')) \
                                    .withColumn('year', col('year')[size('year') - 2]) \
                                    .withColumn('station', split(col('_metadata.file_name'), '.csv')[0]) \

                                  
            dataframes.append(dataframe)

    if dataframes:  
        final_df = dataframes[0] 

        for df in dataframes[1:]: 
            final_df = final_df.unionByName(df, allowMissingColumns=True)

    return final_df.select(col('year'),col('station'),col('LATITUDE'),col('LONGITUDE'),col('TMP'),col('WND'),col('REM'))

    
def create_file(filename, df):
    df.write \
        .format("csv") \
        .option("header", "true") \
        .mode("overwrite") \
        .save(f"file://{save_point}/{filename}" )

def task1(dataframe):
    df = dataframe \
    .withColumn("LATITUDE", col("LATITUDE").cast(FloatType())) \
    .withColumn("LONGITUDE", col("LONGITUDE").cast(FloatType())) \
    .withColumn("TMP", split(col('TMP'), ',')[0].cast(FloatType()) / 10) \
    .filter(
    (col("LATITUDE") >= 30) & 
    (col("LATITUDE") <= 60) & 
    (col("LONGITUDE") >= -135) & 
    (col("LONGITUDE") <= -90)
    ).groupBy(col("TMP"))\
    .agg(count('*').alias("OCC")) \
    .orderBy(col("OCC").desc(), col("TMP").asc())\
    .withColumn('CORDS', lit('[(60,-135);(30,-90)]')) \
    .select(col("CORDS"), col("TMP"), col("OCC"))\
    .limit(10)

    create_file('gruppo_6_r1',df)
    
def task2(dataframe):
    df = dataframe \
    .select(col("WND"), col("station")) \
    .withColumn("WND", split(col("WND"), ',')[1]) \
    .groupBy(col("WND"), col("station")) \
    .agg(count('*').alias('OCC'))\
    .orderBy(col("station").asc())
    
    df_max=df.groupBy(col("WND")).max('OCC').select(col("WND"),col("max(OCC)").alias("OCC"))
    
    join = df.join(df_max,['WND', 'OCC'], "inner") \
           .select(col('WND'),col('station'), col('OCC')) \
           .orderBy(col("WND").asc())
    
    create_file('gruppo_6_r2', join) 

def task3(dataframe):
    precipitation_pattern = r'HOURLY INCREMENTAL PRECIPITATION VALUES \(IN\):([0-9T. ]+)'
    df = dataframe.withColumn("precipitation_raw", regexp_extract(col("REM"), precipitation_pattern, 1)).filter(col("precipitation_raw") != "")
    df = df.withColumn("precipitation_list", split(col("precipitation_raw"), " "))
    df = df.withColumn("precipitation_list", expr("transform(precipitation_list, x -> case when x = 'T' then '0' else x end)"))
    df = df.withColumn("precipitation", explode(col("precipitation_list"))) \
           .withColumn("precipitation", col("precipitation").cast(FloatType()))
    window_spec = Window.partitionBy("year").orderBy(col("AVG").asc())
    df=df.groupBy("year","station").agg(round(avg("precipitation"), 5).alias("AVG")).orderBy(col('AVG').asc()).withColumn("rank", row_number().over(window_spec)) \
       .filter(col("rank") <= 10) \
       .drop("rank")
    create_file('gruppo_6_r3', df)


if __name__ == '__main__':
    union_df = readCsv()
    task1(union_df)
    task2(union_df)
    task3(union_df)

