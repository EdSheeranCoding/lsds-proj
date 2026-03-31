from pyspark import SparkContext, SparkConf
from pyspark.sql.functions import *
import sys, json, os, shutil

output_path = "/opt/bitnami/spark/output/reverse-index"
_, source = sys.argv

conf = SparkConf().setAppName("spark-reverse-index")
sc = SparkContext(conf=conf)

# Assume that we call the code like this, since there were no specifications
# we used the following command: 
'''
docker-compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/bitnami/spark/app/spark_reverse_index.py /opt/bitnami/spark/app/data/wikipedia10.json
'''
file_rdd = sc.textFile(source)

articles = file_rdd.map(lambda line: json.loads(line))

id_doc_abstract = articles.map(lambda x: (x["identifier"], set(x.get("abstract", "").replace("(", "").replace('"', "").replace(")", "").replace(",", " ").replace(".", "").replace(":", "").split())))

# (word, docId)
map_words_id = id_doc_abstract.flatMap(lambda x: [(word, x[0]) for word in x[1]])

# (word, [docId])
word_doc_list = map_words_id.map(lambda x: (x[0], [x[1]]))

# (word, list of docId)
reduce_key = word_doc_list.reduceByKey(lambda a,b: a + b)

# correct format
t = reduce_key.mapValues(lambda x: " ".join(str(doc_id) for doc_id in x))
final_output = t.map(lambda x: f"{x[0]} {x[1]}")

if os.path.exists(output_path):
    shutil.rmtree(output_path)

# decided to put this path so that the final output is accessible to all nodes, 
# not only the worker with this task
final_output.saveAsTextFile(output_path)

sc.stop()
