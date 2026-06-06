import os
import urllib.request
import ssl

data_dir = "data"
os.makedirs(data_dir, exist_ok=True)

data_dir1 = "hadoop/bin"
os.makedirs(data_dir1, exist_ok=True)

hadoop_home = os.path.abspath("hadoop")   # <-- absolute path
os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)

urls_and_paths = {
    "https://raw.githubusercontent.com/saiadityaus1/SparkCore1/master/test.txt":os.path.join(data_dir, "test.txt"),
    "https://github.com/saiadityaus1/SparkCore1/raw/master/winutils.exe":os.path.join(hadoop_home, "bin", "winutils.exe"),
    "https://github.com/saiadityaus1/SparkCore1/raw/master/hadoop.dll":os.path.join(hadoop_home, "bin", "hadoop.dll")
}

# Create an unverified SSL context
ssl_context = ssl._create_unverified_context()

for url, path in urls_and_paths.items():
    # Use the unverified context with urlopen
    with urllib.request.urlopen(url, context=ssl_context) as response, open(path, 'wb') as out_file:
        data = response.read()
        out_file.write(data)
import os, urllib.request, ssl; ssl_context = ssl._create_unverified_context(); [open(path, 'wb').write(urllib.request.urlopen(url, context=ssl_context).read()) for url, path in { "https://github.com/saiadityaus1/test1/raw/main/df.csv": "df.csv", "https://github.com/saiadityaus1/test1/raw/main/df1.csv": "df1.csv", "https://github.com/saiadityaus1/test1/raw/main/dt.txt": "dt.txt", "https://github.com/saiadityaus1/test1/raw/main/file1.txt": "file1.txt", "https://github.com/saiadityaus1/test1/raw/main/file2.txt": "file2.txt", "https://github.com/saiadityaus1/test1/raw/main/file3.txt": "file3.txt", "https://github.com/saiadityaus1/test1/raw/main/file4.json": "file4.json", "https://github.com/saiadityaus1/test1/raw/main/file5.parquet": "file5.parquet", "https://github.com/saiadityaus1/test1/raw/main/file6": "file6", "https://github.com/saiadityaus1/test1/raw/main/prod.csv": "prod.csv", "https://raw.githubusercontent.com/saiadityaus1/test1/refs/heads/main/state.txt": "state.txt", "https://github.com/saiadityaus1/test1/raw/main/usdata.csv": "usdata.csv", "https://github.com/saiadityaus1/SparkCore1/raw/refs/heads/master/data.orc": "data.orc", "https://github.com/saiadityaus1/test1/raw/main/usdata.csv": "usdata.csv", "https://raw.githubusercontent.com/saiadityaus1/SparkCore1/refs/heads/master/rm.json": "rm.json"}.items()]

# ======================================================================================

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys
import os
import urllib.request
import ssl

python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path
os.environ['HADOOP_HOME'] = hadoop_home
os.environ['JAVA_HOME'] = r'C:\Users\DELL\.jdks\corretto-1.8.0_472'        #  <----- 🔴JAVA PATH🔴
######################🔴🔴🔴################################

#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-avro_2.12:3.5.4 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 pyspark-shell'


conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ####################################

####     1
data = [(1,"Shashi"),(2,"Ram"),(1,"Shashi"),(3,"Amit")]
df = spark.createDataFrame(data,["customer_id","name"])

df.groupBy("customer_id").count().filter("count > 1").show()

#####    2
data=[(1,"a"),(2,"b"),(3,"c"),(1,"a")]

df =spark.createDataFrame(data,["customer_id","name"])

df.groupby("customer_id").count().filter("count >1").show()


######    3  Remove Duplicate Keep Latest

from pyspark.sql.window import Window

data=[(1,"a"),(2,"b"),(3,"c"),(1,"a")]

df =spark.createDataFrame(data,["customer_id","name"])

w = Window.partitionBy("customer_id").orderBy(col("name").desc())

df = df.withColumn("rn", row_number().over(w)) .filter(col("rn") == 1).drop("rn")

df.show()




######    4

data = [
    (1, "Shashi", 15),
    (2, "Ram", 28),
    (3, "Amit", 65),
    (4, "Neha", 17)
]

df = spark.createDataFrame(data, ["id", "name", "age"])

df = df.withColumn("category",when(col("age") < 18, "Minor").when(col("age") < 60, "Adult").otherwise("Senior")
                   )

df.show()

######5  find Duplicate customer's records

data = [(1,"Shashi"),(2,"Ram"),(1,"Shashi"),(3,"Amit")]
df = spark.createDataFrame(data,["customer_id","name"])

# Find duplicate records based on all columns
# First, group by all columns, count the occurrences, and filter for counts > 1
duplicate_records = df.groupBy(df.columns).count().filter("count > 1")
print("Duplicate Records:")
duplicate_records.show()

# Alternatively, if you want to find duplicates based only on customer_id, 
# but show the full records:
from pyspark.sql import Window
from pyspark.sql.functions import count
windowSpec = Window.partitionBy("customer_id")
df_with_count = df.withColumn("count", count("*").over(windowSpec))
duplicates_by_id = df_with_count.filter(col("count") > 1).drop("count")
print("Records with duplicate customer_id:")
duplicates_by_id.show()