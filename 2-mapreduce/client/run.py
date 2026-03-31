import sys
import time
import httpx

MASTER_URL = "http://localhost:8000"


def get_status_string(job):
    if job["status"] == "completed":
        return "completed"

    # Count completed mappers
    mappers_done = sum(1 for m in job["mappers"] if m["status"] == "completed")
    total_mappers = len(job["mappers"])

    # Check if still mapping
    if mappers_done < total_mappers:
        return f"in-progress - mapping ({mappers_done}/{total_mappers} partitions done)"

    # Count completed reducers
    reducers_done = sum(1 for r in job["reducers"] if r["status"] == "completed")
    total_reducers = len(job["reducers"])

    return f"in-progress - reducing ({reducers_done}/{total_reducers} partitions done)"


def main():
    if len(sys.argv) != 5:
        print("Usage: python run.py <data_folder> <map_partitions> <reduce_partitions> <app_name>")
        sys.exit(1)

    data_folder = sys.argv[1]
    map_partitions = int(sys.argv[2])
    reduce_partitions = int(sys.argv[3])
    app_name = sys.argv[4]

    # Create job
    response = httpx.post(f"{MASTER_URL}/jobs", json={
        "app_name": app_name,
        "data_path": f"/data/{data_folder}",
        "map_partitions": map_partitions,
        "reduce_partitions": reduce_partitions
    })

    job = response.json()
    job_id = job["job_id"]
    print(f"job_id: {job_id}")

    # Poll until complete
    last_status = None
    while True:
        response = httpx.get(f"{MASTER_URL}/jobs/{job_id}")
        job = response.json()

        current_status = get_status_string(job)

        if current_status != last_status:
            print(current_status)
            last_status = current_status

        if job["status"] == "completed":
            break

        time.sleep(0.25)


if __name__ == "__main__":
    main()
