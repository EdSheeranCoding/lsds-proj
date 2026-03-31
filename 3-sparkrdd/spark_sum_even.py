from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SumEven").getOrCreate()
sc = spark.sparkContext

r = sc.textFile("data/numbers2.txt")
nums = r.flatMap(lambda x: x.split()).map(int)
evens = nums.filter(lambda x: x % 2 == 0)

print(evens.sum())

spark.stop()
