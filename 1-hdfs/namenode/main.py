from fastapi import FastAPI, HTTPException
import json
from pathlib import Path
from models import CreateFileRequest, BlockReportRequest
from collections import defaultdict

app = FastAPI()

SETTINGS_PATH = Path(__file__).parent / "settings.json"
CHECKPOINT_PATH = Path(__file__).parent / "checkpoint.json"
JOURNAL_PATH = Path(__file__).parent / "journal.log"

image: dict = {}
block_locations = defaultdict(set)
replication_queue = []


def load_settings() -> dict:
    with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def load_checkpoint() -> dict:
    if not CHECKPOINT_PATH.exists():
        return {}
    with open(CHECKPOINT_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def save_checkpoint(data: dict) -> None:
    with open(CHECKPOINT_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def append_to_journal(operation: str, data: dict) -> None:
    with open(JOURNAL_PATH, "a", encoding="utf-8") as f:
        f.write(f"{operation} {json.dumps(data)}\n")


def apply_journal_entry(img: dict, operation: str, data: dict) -> None:
    if operation == "create-file":
        img[data["file_name"]] = {
            "file_name": data["file_name"],
            "block_size_bytes": data["block_size_bytes"],
            "blocks": []
        }
    elif operation == "create-block":
        file_name = data["file_name"]
        if file_name in img:
            img[file_name]["blocks"].append({
                "number": data["number"],
                "replicas": data["replicas"]
            })
    elif operation == "delete-file":
        file_name = data["file_name"]
        if file_name in img:
            del img[file_name]


@app.on_event("startup")
def startup():
    global image
    image = load_checkpoint()

    if JOURNAL_PATH.exists():
        with open(JOURNAL_PATH, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                parts = line.split(" ", 1)
                if len(parts) == 2:
                    operation = parts[0]
                    data = json.loads(parts[1])
                    apply_journal_entry(image, operation, data)

    save_checkpoint(image)

    with open(JOURNAL_PATH, "w", encoding="utf-8") as f:
        pass


@app.get("/healthcheck")
def healthcheck():
    return {"status": "up"}

@app.get("/datanodes")
def list_datanodes():
    settings = load_settings()
    return {"datanodes": settings["datanodes"]}

@app.post("/files")
def create_file(payload: CreateFileRequest):
    global image
    file_name = payload.file_name.strip()

    if file_name == "":
        raise HTTPException(status_code=400, detail="file_name cannot be empty")
    settings = load_settings()

    if file_name in image:
        raise HTTPException(status_code=409, detail="file already exists")

    file_metadata = {
        "file_name": file_name,
        "block_size_bytes": settings["block_size_bytes"],
        "blocks": []
    }

    append_to_journal("create-file", {
        "file_name": file_name,
        "block_size_bytes": settings["block_size_bytes"]
    })

    image[file_name] = file_metadata

    return file_metadata

@app.get("/files/{filename}")
def get_file(filename: str):
    if filename not in image:
        raise HTTPException(status_code=404, detail="file not found")

    return image[filename]

@app.post("/files/{filename}/blocks")
def add_block(filename: str):
    global image
    settings = load_settings()

    if filename not in image:
        raise HTTPException(status_code=404, detail="file not found")

    file_metadata = image[filename]

    block_number = len(file_metadata["blocks"])

    datanodes = settings["datanodes"]
    replication_factor = settings["replication_factor"]
    total = len(datanodes)

    first_index = block_number % total
    replicas = []
    for r in range(replication_factor):
        dn_index = (first_index + r) % total
        replicas.append(datanodes[dn_index]["id"])

    append_to_journal("create-block", {
        "file_name": filename,
        "number": block_number,
        "replicas": replicas
    })

    file_metadata["blocks"].append({
        "number": block_number,
        "replicas": replicas
    })

    return file_metadata

@app.delete("/files/{filename}", status_code=204)
def delete_file(filename: str):
    global image

    if filename not in image:
        raise HTTPException(status_code=404, detail="file not found")

    append_to_journal("delete-file", {"file_name": filename})

    del image[filename]


@app.post("/block_report")
def block_report(payload: BlockReportRequest):
    blocks_to_remove = []
    blocks_to_replicate = []
    # 1.3.6 underreplicated blocks
    # block locations stores the locations of each block. If a new block is added, then blocks_in_report will have new block.
    datanode_id = payload.datanode_id
    blocks_in_report = set()

    for block in payload.blocks:
        file_name = block.file_name
        block_number = block.block_number

        # keep track of block locations
        key = (file_name, block_number)
        # since block_locations is a defaultdict(set), if we try to add a duplicated key and datanode_id, no error will be raised
        block_locations[key].add(datanode_id)
        blocks_in_report.add(key)

        # If file doesn't exist in image, it was deleted - mark block for removal
        if file_name not in image:
            blocks_to_remove.append({
                "file_name": file_name,
                "block_number": block_number
            })
            continue

        # If block doesn't exist in file's blocks list, mark for removal
        file_metadata = image[file_name]
        block_exists = any(
            b["number"] == block_number for b in file_metadata["blocks"]
        )
        if not block_exists:
            blocks_to_remove.append({
                "file_name": file_name,
                "block_number": block_number
            })

    # once every reported block is in block_in_report
    for key, datanodes in block_locations.items():
        # if a block is in block locations but not in the newest block report, 
        # the block was deleted from that datanode
        if datanode_id in datanodes and key not in blocks_in_report:
            datanodes.remove(datanode_id)

    settings = load_settings()
    replication_factor = settings["replication_factor"]
    # if image has replicas 1, 2 but in the latest block report, 
    # we get that replica 2 is lost, add to replication queue
    for file_name, file_metadata in image.items():
        for block in file_metadata["blocks"]:
            key = (file_name, block["number"])
            current_replicas = block_locations.get(key, set())

            if len(current_replicas) < replication_factor:
                if key not in replication_queue:
                    replication_queue.append(key)

    if replication_queue:
        # block to replicate: 
        file_name, block_number = replication_queue[0]
        key = (file_name, block_number)
        current = block_locations.get(key, set())

        desired_replicas = []
        # get the correct replica numbers (from image)
        for block in image[file_name]["blocks"]:
            if block["number"] == block_number:
                desired_replicas = block["replicas"]
                break
        # if the block report comes from the datanode that has the block (we now from block locations)
        if datanode_id in current:
            # look for replicas that are in image but not in block location (hence underreplicated)
            for target_replicas in desired_replicas:
                if target_replicas not in current:
                    blocks_to_replicate.append({
                    "file_name": file_name,
                    "block_number": block_number,
                    "target_datanode": target_replicas
                    })
                    replication_queue.pop(0)
                    break

    return {
        "blocks_to_replicate": blocks_to_replicate,
        "blocks_to_remove": blocks_to_remove
    }
