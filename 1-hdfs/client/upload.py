import sys
import os
import httpx

# 1) Use sys.argv to read the source path and filename parameters.
# got this code idea from the following page: 
# https://hplgit.github.io/primer.html/doc/pub/input/._input-solarized007.html
try:
    source_path = sys.argv[1]
except IndexError:
    print("You must compile the code in the following way: " \
    "upload.py <source_path> <sshdfs_file_name>")
    sys.exit(1)

try:
    sshdfs_file_name = sys.argv[2]
except IndexError:
    print("You must compile the code in the following way: " \
    "upload.py <source_path> <sshdfs_file_name>")
    sys.exit(1)    

# 2) Check file size and create the file using the POST /files endpoint in the namenode API.
file_size = os.path.getsize(source_path)
response = httpx.post('http://localhost:8000/files', json={'file_name': sshdfs_file_name})

# error handling for the response
if response.status_code == 409:
    print(f"File {sshdfs_file_name} already exists in namenode.")
    sys.exit(1)

if response.status_code != 200:
    print("Error creating file on namenode:", response.text)
    sys.exit(1)

block_size_bytes = response.json()["block_size_bytes"]

print(f"Created file {sshdfs_file_name}")

# error handling in case there's an error with the file opening
try:
    # 4) Read the bytes of the file. For each block:
    with open(source_path, "rb") as f:
        while (block_data := f.read(block_size_bytes)):

            # Add a new block to the file using the POST /files/{filename}/blocks endpoint in the namenode API.
            response_blocks = httpx.post(f'http://localhost:8000/files/{sshdfs_file_name}/blocks')

            if response_blocks.status_code == 404:
                print("The file does not exist in the namenode")

            block = response_blocks.json()["blocks"][-1] 
            block_number = block["number"]
            replica_list = block["replicas"]
            last_replica = replica_list[-1]
            uploaded_block = False

            print(f"Created block {block_number} of file {sshdfs_file_name} with replicas {replica_list}")

            # 7) Upload the block the first datanode using the PUT /files/{filename}/blocks/{block_number}.
            # apply 1.4.4 Client Failover:
            for i, replica in enumerate(replica_list):
                try:
                    # first try to upload to this replica without the pipeline
                    # If this replica fails, we won't try to write in the pipeline. We will only write in the 
                    # pipeline when we know that the datanode works

                    data_url = f"http://localhost:800{replica}/files/{sshdfs_file_name}/blocks/{block_number}"
                    
                    file = {"file": (f"block{block_number}", block_data)}

                    upload_response = httpx.put(data_url, files=file)
                    
                    if upload_response.status_code != 200:
                        raise httpx.RequestError(f"Upload failed with status {upload_response.status_code}")
                                        
                    print(f"Uploaded block {block_number} to the datanode {replica}")
                    uploaded_block = True
                    
                    # building pipeline for remaining replicas
                    remaining_replicas = replica_list[i+1:]
                    
                    if remaining_replicas:
                        pipeline = ",".join(remaining_replicas)
                        pipeline_url = f"{data_url}?pipeline={pipeline}"
                        # send another request to initiate replication along the pipeline
                        try:
                            httpx.put(pipeline_url, files=file)
                        except httpx.RequestError:
                            print(f"Warning: pipeline replication failed for block {block_number}, continuing...")

                    
                    break
                except httpx.RequestError :
                    print(f"Failed to upload block {block_number} on datanode {replica}")
                    if i == len(replica_list) - 1:
                        print("All replicas failed")
                        sys.exit(1)

            # if we have tried all replicas and none of them succeded:
            if not uploaded_block:
                print(f"Failed to upload file {sshdfs_file_name}")
                sys.exit(1)
                
    # after uploading all the blocks:           
    print("Uploaded compleated!!")

except:
    print(f"Something went wrong with the upload. Unable to upload file {sshdfs_file_name}")
    sys.exit(1)