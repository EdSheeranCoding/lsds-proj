from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
sc = spark.sparkContext

r = sc.textFile("data/cat.txt")

bigrams = r.flatMap(lambda line: [(w[i] + " " + w[i+1], 1) for w in [line.split()] for i in range(len(w)-1)])
counts = bigrams.reduceByKey(lambda a, b: a + b)

for bg, n in counts.collect():
    print(bg, n)

spark.stop()
