import os, sys, httpx

# Create a new Python script download.py <hdfs_file_name> <destination_path> 
# that downloads all the blocks from the datanodes and writes them all together 
# to the destination path as the complete file

try:
    hdfs_file_name = sys.argv[1]
except IndexError:
    print("You must compile the code in the following way: " \
    "download.py <hdfs_file_name> <destination_path>")
    sys.exit(1)

try:
    destination_path = sys.argv[2]
except IndexError:
    print("You must compile the code in the following way: " \
    "download.py <hdfs_file_name> <destination_path>")
    sys.exit(1)

if os.path.isdir(destination_path):
    print(f"Destination path is a directory, not a file: {destination_path}")
    sys.exit(1)


# First, retrieve the file metadata using the GET /files/{filename} endpoint of the namenode API.
response_get = httpx.get(f"http://localhost:8000/files/{hdfs_file_name}")

if response_get.status_code == 404:
    print(f"File {hdfs_file_name} does not exist")
    sys.exit(1)

file_metadata = response_get.json()

blocks = file_metadata["blocks"]

# making sure the file is opened correctly
try: 
    with open(destination_path, "wb") as file:
        for block in blocks:
            block_number = block["number"]
            block_replicas = block["replicas"]

            last_replica = block_replicas[-1]

            block_downloaded = False

            #Then, use the GET /files/{filename}/blocks/{block} endpoint of the datanode API 
            # to download each block from one of the replicas.
            for replica in block_replicas:
                try:
                    data_url = f"http://localhost:800{replica}/files/{hdfs_file_name}/blocks/{block_number}"
                    
                    block_response = httpx.get(data_url)

                    # if we get that the block does not exist in that datanode BUT there are still replicas:
                    if block_response.status_code == 404:
                        print(f"Block {block_number} does not exist in datanode {replica}")
                        print("Trying next replica")
                        continue
                    else:
                        file.write(block_response.content)
                        block_downloaded = True
                        print(f"Block {block_number} added to file from datanode {replica}")
                        break

                except httpx.RequestError:
                    print(f"Datanode {replica} is unreacheable")
                    # if we have tried all the replicas:
                    if replica == last_replica:
                        print(f"Last replica failed, unable to download file {hdfs_file_name}")
                        sys.exit(1)

            # once we have tried all the replicas and we haven't downloaded the block
            if not block_downloaded:
                print(f"Failed to download block {block_number}")
                sys.exit(1)

    print(f"File {hdfs_file_name} downloaded correctly to {destination_path}")

except OSError as error:
    print(f"Failed to open destination file {destination_path}: {error}")
    sys.exit(1)