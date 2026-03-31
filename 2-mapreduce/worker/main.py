from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel
from importlib import import_module
import sys
import os
import httpx
sys.path.append("/apps")

app = FastAPI()

class MapTaskDetails(BaseModel):
    job_id: str
    app_name: str
    data_path: str
    map_partition: int
    reduce_partitions: int

class ReduceTaskDetails(BaseModel):
    job_id: str
    app_name: str
    reduce_partition: int
    intermediate_partitions: list


def load_app(app_name):
    module = import_module(app_name)
    return (
        getattr(module, "map"),
        getattr(module, "reduce"),
        getattr(module, "partitioner"),
    )

def run_map(task: MapTaskDetails):
    app_name = task.app_name
    # Dynamically import the map function from the client Python app
    map_function, _, partition_function = load_app(app_name)
    
    # Call the map function from the client with: key (name of the partition file)
    # and value (content of the partition file)
    input_file = f"{task.data_path}/{task.map_partition}"
    # adapted the following code: 
    # #https://medium.com/@Bhanu.TejaKo/error-handling-in-file-operations-in-python-753527b39b56
    try: 
        with open(input_file, mode="r") as f:
            value = f.read()
    except FileNotFoundError:
        print("Error: The file was not found.")
        return
    except PermissionError:
        print("Error: Permission denied. Unable to access the file.")
        return
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        return
    
    # map_partition is an int --> map_function expects string
    key = str(task.map_partition)
    map_results = map_function(key, value)

    # Store the list of (key, value) returned by the user's map function in the
    # correct file of the outputs directory.
    for key, value in map_results:
        reduce_partition = partition_function(key, task.reduce_partitions)
        file_output = f"/outputs/{task.job_id}/{task.map_partition}/{reduce_partition}"

        os.makedirs(os.path.dirname(file_output), exist_ok=True)
        with open(file_output, mode="a") as f:
            f.write(f"{key} {value}\n")

    # Notify master that map task is completed
    httpx.post(f"http://master:80/jobs/{task.job_id}/map/{task.map_partition}/completed")
        
def run_reduce(task: ReduceTaskDetails):
    temporal_dict = dict()
    for map_worker in task.intermediate_partitions:
        # for each map_worker, get the dictionary
        response = httpx.get(map_worker)
        list_map_output = response.json()
        # group each key with all of its values
        for key, value in list_map_output.items():
            if key not in temporal_dict:
                temporal_dict[key] = list()
            
            # extend and not append bc we are adding a list with another list
            temporal_dict[key].extend(value)

    # Dynamically import the reduce function from the client Python app similar to the map
    app_name = task.app_name

    _, reduce_function, _ = load_app(app_name)

    try:
        # The result of the map is stored in many files, one per reduce task:
        # Each of these files has the reduce partition number as its name
        file_output = f"/results/{task.job_id}/{task.reduce_partition}"
        os.makedirs(os.path.dirname(file_output), exist_ok=True)

        with open(file_output, "a") as f:
            for key, values in temporal_dict.items():
                response_reduce_function = reduce_function(key, values)
                f.write(f"{key} {response_reduce_function}\n")
    except FileNotFoundError:
        print("Results directory does not exist")
        return
    except PermissionError:
        print("Permission denied when writing results")
        return

    # Notify master that reduce task is completed
    httpx.post(f"http://master:80/jobs/{task.job_id}/reduce/{task.reduce_partition}/completed")

@app.get("/healthcheck")
def healthcheck():
    return {"status": "up"}

@app.post("/map")
async def map_task(task: MapTaskDetails, background_task: BackgroundTasks):
    # The map endpoint receives a body with the details of the map task 
    # and starts processing it in the background immediately after sending the response.
    background_task.add_task(run_map, task)
    return {"status": "in-progress"}

#GET /map-output?job_id=617d9970-9b4c-4025-beb8-16ff03afc8d2&map_partition=2&reduce_partition=1"
@app.get("/map-output")
def map_output(job_id: str, map_partition: int, reduce_partition: int):
    # map output is in the following path:
    file_output = f"/outputs/{job_id}/{map_partition}/{reduce_partition}"

    key_value_dict = dict()
    try: 
        with open(file_output, mode="r") as f:
                # each line is: day 1
                for line in f:
                    stripped_line = line.strip()
                    key, value = stripped_line.split(" ", 1)

                    if key not in key_value_dict:
                        key_value_dict[key] = list()
                    
                    key_value_dict[key].append(value)
    except FileNotFoundError:
        # file doesn't exist
        return {}
    except PermissionError:
        print("Error: Permission denied. Unable to access the file.")
        return {}
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        return {}
    return key_value_dict


@app.post("/reduce")
async def reduce_task(task: ReduceTaskDetails, background_task: BackgroundTasks):
    background_task.add_task(run_reduce, task)
    return {"status": "in-progress"}