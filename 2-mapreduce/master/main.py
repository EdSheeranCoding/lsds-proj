from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import uuid
import json
import httpx
import asyncio

# worker config
with open("config.json", "r") as f:
    config = json.load(f)
    workers = config["workers"]

# memory for all jobs
jobs = {}

# track healthy workers
healthy_workers = set(workers)

# track busy workers ones actively on proc
busy_workers = set()

# queue for pending tasks
pending_tasks = []


def get_healthy_worker(partition):
    if not healthy_workers:
        return None
    for i in range(len(workers)):
        worker_url = workers[(partition + i) % len(workers)]
        if worker_url in healthy_workers:
            return worker_url
    return None


def get_available_worker(partition):
    if not healthy_workers:
        return None
    for i in range(len(workers)):
        worker_url = workers[(partition + i) % len(workers)]
        if worker_url in healthy_workers and worker_url not in busy_workers:
            return worker_url
    return None


def process_pending_tasks():
    tasks_to_remove = []

    for i, task in enumerate(pending_tasks):
        worker_url = get_available_worker(task["partition"])
        if not worker_url:
            break

        worker_name = worker_url.replace("http://", "")
        busy_workers.add(worker_url)

        if task["type"] == "map":
            job = jobs[task["job_id"]]
            for mapper in job["mappers"]:
                if mapper["partition"] == task["partition"]:
                    mapper["worker"] = worker_name
                    mapper["status"] = "in-progress"
                    break

            httpx.post(f"{worker_url}/map", json={
                "job_id": task["job_id"],
                "app_name": task["app_name"],
                "data_path": task["data_path"],
                "map_partition": task["partition"],
                "reduce_partitions": task["reduce_partitions"]
            })

        elif task["type"] == "reduce":
            job = jobs[task["job_id"]]
            for reducer in job["reducers"]:
                if reducer["partition"] == task["partition"]:
                    reducer["worker"] = worker_name
                    reducer["status"] = "in-progress"
                    break

            httpx.post(f"{worker_url}/reduce", json={
                "job_id": task["job_id"],
                "app_name": task["app_name"],
                "reduce_partition": task["partition"],
                "intermediate_partitions": task["intermediate_partitions"]
            })

        tasks_to_remove.append(i)

    for i in reversed(tasks_to_remove):
        pending_tasks.pop(i)


def reassign_tasks_from_worker(worker_url):
    worker_name = worker_url.replace("http://", "")

    for job_id, job in jobs.items():
        if job["status"] == "completed":
            continue

        # Reassign map tasks
        for mapper in job["mappers"]:
            if mapper["worker"] == worker_name and mapper["status"] == "in-progress":
                new_worker_url = get_healthy_worker(mapper["partition"])
                if new_worker_url:
                    new_worker_name = new_worker_url.replace("http://", "")
                    mapper["worker"] = new_worker_name
                    httpx.post(f"{new_worker_url}/map", json={
                        "job_id": job_id,
                        "app_name": job["app_name"],
                        "data_path": job["data_path"],
                        "map_partition": mapper["partition"],
                        "reduce_partitions": job["reduce_partitions"]
                    })

        # Reassign reduce tasks
        for reducer in job["reducers"]:
            if reducer["worker"] == worker_name and reducer["status"] == "in-progress":
                new_worker_url = get_healthy_worker(reducer["partition"])
                if new_worker_url:
                    new_worker_name = new_worker_url.replace("http://", "")
                    reducer["worker"] = new_worker_name

                    intermediate_partitions = []
                    for mapper in job["mappers"]:
                        map_worker_url = f"http://{mapper['worker']}"
                        url = f"{map_worker_url}/map-output?job_id={job_id}&map_partition={mapper['partition']}&reduce_partition={reducer['partition']}"
                        intermediate_partitions.append(url)

                    httpx.post(f"{new_worker_url}/reduce", json={
                        "job_id": job_id,
                        "app_name": job["app_name"],
                        "reduce_partition": reducer["partition"],
                        "intermediate_partitions": intermediate_partitions
                    })


async def healthcheck_workers():
    while True:
        await asyncio.sleep(30)
        for worker_url in workers:
            try:
                response = httpx.get(f"{worker_url}/healthcheck", timeout=5)
                if response.status_code == 200:
                    healthy_workers.add(worker_url)
                else:
                    if worker_url in healthy_workers:
                        healthy_workers.discard(worker_url)
                        reassign_tasks_from_worker(worker_url)
            except Exception:
                if worker_url in healthy_workers:
                    healthy_workers.discard(worker_url)
                    reassign_tasks_from_worker(worker_url)


app = FastAPI()


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(healthcheck_workers())


class JobRequest(BaseModel):
    app_name: str
    data_path: str
    map_partitions: int
    reduce_partitions: int


@app.get("/healthcheck")
def healthcheck():
    return {"status": "up"}


@app.post("/jobs")
def create_job(job_request: JobRequest):

    job_id = str(uuid.uuid4())

    mappers = []
    for partition in range(job_request.map_partitions):
        mappers.append({
            "worker": None,
            "status": "pending",
            "partition": partition
        })

    reducers = []
    for partition in range(job_request.reduce_partitions):
        reducers.append({
            "worker": None,
            "status": "idle",
            "partition": partition
        })

    job = {
        "job_id": job_id,
        "app_name": job_request.app_name,
        "data_path": job_request.data_path,
        "map_partitions": job_request.map_partitions,
        "reduce_partitions": job_request.reduce_partitions,
        "mappers": mappers,
        "reducers": reducers,
        "status": "in-progress"
    }

    jobs[job_id] = job

    for mapper in job["mappers"]:
        partition = mapper["partition"]
        worker_url = get_available_worker(partition)

        if worker_url:
            worker_name = worker_url.replace("http://", "")
            busy_workers.add(worker_url)

            mapper["worker"] = worker_name
            mapper["status"] = "in-progress"

            httpx.post(f"{worker_url}/map", json={
                "job_id": job_id,
                "app_name": job_request.app_name,
                "data_path": job_request.data_path,
                "map_partition": partition,
                "reduce_partitions": job_request.reduce_partitions
            })
        else:
            pending_tasks.append({
                "type": "map",
                "job_id": job_id,
                "app_name": job_request.app_name,
                "data_path": job_request.data_path,
                "partition": partition,
                "reduce_partitions": job_request.reduce_partitions
            })

    return job

@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    return jobs[job_id]


@app.post("/jobs/{job_id}/map/{partition}/completed")
def map_completed(job_id: str, partition: int):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")

    job = jobs[job_id]

    # find the mapper for this partition
    for mapper in job["mappers"]:
        if mapper["partition"] == partition:
            if mapper["status"] == "completed":
                raise HTTPException(status_code=409, detail="Already completed")
            mapper["status"] = "completed"

            worker_url = f"http://{mapper['worker']}"
            if worker_url in busy_workers:
                busy_workers.remove(worker_url)
            break
    
    process_pending_tasks()

    # check if all mappers are completed
    all_maps_done = all(m["status"] == "completed" for m in job["mappers"])

    if all_maps_done:
        # trigger reduce tasks
        for reducer in job["reducers"]:
            reduce_partition = reducer["partition"]
            worker_url = get_healthy_worker(reduce_partition)
            if not worker_url:
                continue
            worker_name = worker_url.replace("http://", "")
            busy_workers.add(worker_url)

            reducer["worker"] = worker_name
            reducer["status"] = "in-progress"

            # make intermediate_partitions URLs
            intermediate_partitions = []
            for mapper in job["mappers"]:
                map_worker_url = f"http://{mapper['worker']}"
                url = f"{map_worker_url}/map-output?job_id={job_id}&map_partition={mapper['partition']}&reduce_partition={reduce_partition}"
                intermediate_partitions.append(url)

            httpx.post(f"{worker_url}/reduce", json={
                "job_id": job_id,
                "app_name": job["app_name"],
                "reduce_partition": reduce_partition,
                "intermediate_partitions": intermediate_partitions
            })

    return {"message": "Status updated"}


@app.post("/jobs/{job_id}/reduce/{partition}/completed")
def reduce_completed(job_id: str, partition: int):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")

    job = jobs[job_id]

    # find the reducer for this partition
    for reducer in job["reducers"]:
        if reducer["partition"] == partition:
            if reducer["status"] == "completed":
                raise HTTPException(status_code=409, detail="Already completed")
            reducer["status"] = "completed"
            worker_url = f"http://{reducer['worker']}"
            if worker_url in busy_workers:
                busy_workers.remove(worker_url)
            break
    
    process_pending_tasks()
    
    # check if all reducers are completed
    all_reduces_done = all(r["status"] == "completed" for r in job["reducers"])

    if all_reduces_done:
        job["status"] = "completed"

    return {"message": "Status updated"}
