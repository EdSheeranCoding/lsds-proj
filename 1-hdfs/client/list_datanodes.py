import httpx

# [1.4.1] List datanodes (^^)]

# Retrieve the id, host and port of each datanode using the namenode API.
response = httpx.get("http://localhost:8000/datanodes")

# Then, print each of them in a line using this format: <id>@<host>:<port>
response_list_datanodes = response.json()["datanodes"]

for datanode in response_list_datanodes:
    print(f"{datanode['id']}@{datanode['host']}:{datanode['port']}")