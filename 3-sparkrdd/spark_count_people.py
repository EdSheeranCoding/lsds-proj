from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CountPeople").getOrCreate()
sc = spark.sparkContext

r = sc.textFile("data/people.txt")

cities = r.map(lambda x: x.split()[2])
counts = cities.map(lambda c: (c, 1)).reduceByKey(lambda a, b: a + b)
for city, n in counts.collect():
    print(city, n)

spark.stop()
