from fastapi import FastAPI, UploadFile, HTTPException
from fastapi.responses import FileResponse
from pathlib import Path
import httpx
import asyncio
import os
import logging

app = FastAPI()

STORAGE_PATH = Path("/app/storage")
DATANODE_ID = os.environ.get("DATANODE_ID", "1")
NAMENODE_URL = "http://namenode:80"


@app.get("/healthcheck")
def healthcheck():
    return {"status": "up"}


@app.put("/files/{filename}/blocks/{block_number}")
async def write_block(filename, block_number, file: UploadFile, pipeline=None):
    file_dir = STORAGE_PATH / filename
    file_dir.mkdir(parents=True, exist_ok=True)

    block_path = file_dir / str(block_number)
    content = await file.read()

    with open(block_path, "wb") as f:
        f.write(content)

    if pipeline:
        pipeline_ids = pipeline.split(",")
        next_datanode_id = pipeline_ids[0]
        remaining_pipeline = ",".join(pipeline_ids[1:]) if len(pipeline_ids) > 1 else None

        next_url = f"http://datanode{next_datanode_id}:80/files/{filename}/blocks/{block_number}"
        if remaining_pipeline:
            next_url += f"?pipeline={remaining_pipeline}"

        try:
            async with httpx.AsyncClient() as client:
                await client.put(next_url, files={"file": ("block", content)})
        except httpx.RequestError as e:
            logging.warning(f"{e}: Pipeline failed at datanode {next_datanode_id}")

    return {"status": "ok"}


@app.get("/files/{filename}/blocks/{block_number}")
def read_block(filename: str, block_number: int):
    block_path = STORAGE_PATH / filename / str(block_number)
    if not block_path.exists():
        raise HTTPException(status_code=404, detail="Block not found")
    return FileResponse(block_path)


async def background_loop():
    while True:
        await asyncio.sleep(30)

        blocks = []
        if STORAGE_PATH.exists():
            for file_dir in STORAGE_PATH.iterdir():
                if file_dir.is_dir():
                    file_name = file_dir.name
                    for block_file in file_dir.iterdir():
                        if block_file.is_file():
                            block_number = int(block_file.name)
                            blocks.append({
                                "file_name": file_name,
                                "block_number": block_number
                            })

        async with httpx.AsyncClient() as client:
            response = await client.post(
                f"{NAMENODE_URL}/block_report",
                json={"datanode_id": DATANODE_ID, "blocks": blocks}
            )
            result = response.json()

            for block in result.get("blocks_to_remove", []):
                block_path = STORAGE_PATH / block["file_name"] / str(block["block_number"])
                
                if block_path.exists():
                    block_path.unlink()
                    logging.info(f"Removed block {block['file_name']}/{block['block_number']}")
                
                file_dir = STORAGE_PATH / block["file_name"]

                if file_dir.exists() and not any(file_dir.iterdir()):
                    file_dir.rmdir()


@app.on_event("startup")
async def schedule_periodic():
    loop = asyncio.get_event_loop()
    loop.create_task(background_loop())
