import os
from fastapi import FastAPI, HTTPException
from app.kraft import KRaft
from app.TopicPartitionLog import TopicPartitionLog
from pydantic import BaseModel
import asyncio
import httpx
from random import uniform

def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default

app = FastAPI()
kraft = KRaft(my_voter_id=env_int("BROKER_ID", 1), voter_count=5)
topic_partition_log = TopicPartitionLog()

last_offset_for_partition = {}

def get_leader_id():
    leader = kraft.get_leader()
    if leader != -1:
        return int(leader)
    return env_int("LEADER_BROKER_ID", 1)


class ConsumeRequest(BaseModel):
    last_offset: int
    topic_partition: str
    max_batch_size: int
    # if one given, str, else, default is None
    follower_broker_id: str | None = None

class ProduceRequest(BaseModel):
    key: str
    payload: str
    topic_partition: str
    acks: str

class VoteRequest(BaseModel):
    candidate_epoch: int
    last_offset: int
    last_offset_epoch: int
    candidate_id: str

class MetadataRequest(BaseModel):
    last_offset: int
    last_offset_epoch: int
    max_batch_size: int
    follower_broker_id: str

class BeginQuorumRequest(BaseModel):
    leader_id: str
    leader_epoch: int

@app.get("/healthcheck")
def healthcheck():
    return {
        "status": "up",
        "broker_id": env_int("BROKER_ID", 1),
        "leader_broker_id": get_leader_id(),
    }

@app.post("/admin/v1/topics", status_code=201)
def create_topic(body: dict):
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    # 1) Solo líder acepta
    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"leader is {leader_id}, can't accept")

    topic_name = body.get("topic_name")
    partition_count = body.get("partition_count")

    # 2) Validaciones del enunciado
    if not isinstance(topic_name, str) or not topic_name:
        raise HTTPException(status_code=400, detail="invalid topic_name")

    if "-" in topic_name:
        raise HTTPException(status_code=400, detail="topic name contains dashes ('-')")

    if not isinstance(partition_count, int) or partition_count < 1:
        raise HTTPException(status_code=400, detail="invalid partition_count")

    # 3) Ya existe?
    if topic_name in kraft.state["topics"]:
        raise HTTPException(status_code=409, detail=f"topic {topic_name} already exists")

    # 4) Persistir en el log
    event_body = {"topic_name": topic_name, "partition_count": partition_count}
    kraft.append_to_metadata_log("create-topic", event_body)
    topic_partition_log.create_folder_topic_partition(topic_name, partition_count)

    # 5) Construir respuesta esperada
    replicas = ["1", "2", "3", "4", "5"]
    partitions = [
        {"id": f"{topic_name}-{i}", "replica_brokers": replicas}
        for i in range(1, partition_count + 1)
    ]

    return {"topic_name": topic_name, "partitions": partitions}

@app.get("/admin/v1/topics")
def list_topics():
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    # Solo líder responde (según enunciado)
    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"leader is {leader_id}, can't accept")

    replicas = ["1", "2", "3", "4", "5"]

    topics_out = []
    # kraft.state["topics"] tiene: {topic_name: {"topic_name":..., "partition_count":...}}
    for name, data in kraft.state["topics"].items():
        n = int(data["partition_count"])
        partitions = [
            {"id": f"{name}-{i}", "replica_brokers": replicas}
            for i in range(1, n + 1)
        ]
        topics_out.append({"topic_name": name, "partitions": partitions})

    return {"topics": topics_out}

@app.delete("/admin/v1/topics/{topic_name}", status_code=204)
def delete_topic(topic_name: str):
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    # Solo el líder puede aceptar
    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"leader is {leader_id}, can't accept")

    # Si no existe
    if topic_name not in kraft.state["topics"]:
        raise HTTPException(status_code=404, detail="topic not found")

    # Persistir en metadata log
    body = {"topic_name": topic_name}
    kraft.append_to_metadata_log("delete-topic", body)
    topic_partition_log.delete_topic_partition_log(topic_name)

    # 204 no devuelve body
    return

@app.post("/data/v1/produce", status_code=204)
def produce(body: ProduceRequest):
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    # 1) Solo líder acepta
    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"Leader is {leader_id}, while broker is {broker_id}, can't accept")

    key = body.key
    payload = body.payload
    topic_name_partition = body.topic_partition
    acks = body.acks

    topic_name, topic_partition = topic_name_partition.split("-")

    # extra validations copied from create_topic
    try:
        topic_partition = int(topic_partition)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid partition number")

    if not isinstance(topic_name, str) or not topic_name:
        raise HTTPException(status_code=400, detail="Invalid topic_name")

    if "-" in topic_name:
        raise HTTPException(status_code=400, detail="Topic name contains dashes ('-')")


    # 3) Ya existe?
    if topic_name not in kraft.state["topics"]:
        raise HTTPException(status_code=404, detail=f"Topic {topic_name} doesn't exist")
    
    partition_count = kraft.state["topics"][topic_name]["partition_count"]
    if topic_partition < 1 or topic_partition > partition_count:
        raise HTTPException(status_code=404, detail=f"Partition {topic_partition} does not exist for topic {topic_name}")    

    topic_partition_log.append_record(key, payload, topic_name_partition)

    return {"message": "Produced message"}

@app.post("/data/v1/consume", status_code=200)
def consume(body: ConsumeRequest):
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    # 1) Solo líder acepta
    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"Leader is {leader_id}, while broker is {broker_id}, can't accept")

    last_offset = body.last_offset
    max_batch_size = body.max_batch_size
    topic_name_partition = body.topic_partition
    follower_broker_id = body.follower_broker_id

    topic_name, topic_partition = topic_name_partition.split("-")

    # extra validations copied from create_topic
    try:
        topic_partition = int(topic_partition)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid partition number")

    if not isinstance(topic_name, str) or not topic_name:
        raise HTTPException(status_code=400, detail="Invalid topic_name")

    if "-" in topic_name:
        raise HTTPException(status_code=400, detail="Topic name contains dashes ('-')")


    # 3) Ya existe?
    if topic_name not in kraft.state["topics"]:
        raise HTTPException(status_code=404, detail=f"Topic {topic_name} doesn't exist")
    
    partition_count = kraft.state["topics"][topic_name]["partition_count"]
    if topic_partition < 1 or topic_partition > partition_count:
        raise HTTPException(status_code=404, detail=f"Partition {topic_partition} does not exist for topic {topic_name}")    
    
    # if everything is correct, read logs
    records, last_offset_read = topic_partition_log.consume_record(last_offset, topic_name_partition, max_batch_size)
    
    return {"last_offset": last_offset_read, "records": records}

@app.post("/kraft/v1/voteRequest", status_code=200)
def vote_request(body: VoteRequest):
    vote = kraft.vote_for_candidate(
        body.candidate_epoch,
        body.last_offset,
        body.last_offset_epoch,
        body.candidate_id
    )
    if vote:
        return {"granted": True}
    return {
        "granted": False,
        "leader_epoch": kraft.quorum_state["leader_epoch"],
        "leader_id": kraft.quorum_state["leader_id"]
    }

@app.post("/kraft/v1/beginQuorumEpoch", status_code=200)
def begin_quorum_epoch(body: BeginQuorumRequest):
    accepted = kraft.new_leader(body.leader_id, body.leader_epoch)
    if accepted:
        return {"accepted": True}
    return {
        "accepted": False,
        "leader_epoch": kraft.quorum_state["leader_epoch"],
        "leader_id": kraft.quorum_state["leader_id"]
    }

async def background_loop():
    while True:
        # to ensure the leader doesn't call itself
        # we do this inside the while loop, bc when elections come, some broker might
        # become the leader. (So they where replicating before, but now they won't)
        broker_id = env_int("BROKER_ID", 1)
        leader_id = get_leader_id()

        if broker_id != leader_id:
            try:
                response_topics = httpx.get(f"http://broker{leader_id}:8000/admin/v1/topics", timeout=5.0)
                topics = response_topics.json()["topics"]
                for topic in topics:
                    partitions = topic["partitions"]
                    for partition in partitions:
                        if str(broker_id) in partition["replica_brokers"]:
                            try:
                                topic_partition = partition["id"]
                                response_consume = httpx.post(f"http://broker{leader_id}:8000/data/v1/consume",
                                                              json={"topic_partition": topic_partition,
                                                                    "last_offset": last_offset_for_partition.get(topic_partition, -1),
                                                                    "max_batch_size": -1,
                                                                    "follower_broker_id": str(broker_id)})
                                if response_consume.status_code == 421:
                                    print(f"Tried to consume but got status code {response_consume.status_code}. Broker is not the leader")
                                    continue
                                elif response_consume.status_code == 404:
                                    print("Topic or partition don't exist")
                                else:
                                    records = response_consume.json()["records"]
                                    # only replicate in case of new records
                                    if records:
                                        last_offset_for_partition[topic_partition] = topic_partition_log.replicate_records(records, topic_partition)
                                        print("Record appended")

                            except Exception:
                                continue

            except Exception:
                # leader is unreachable, setting quorum_state to -1 triggers the election_loop
                kraft.quorum_state["leader_id"] = -1
                kraft._persist_quorum_state(kraft.quorum_state)

            await asyncio.sleep(5)

        else:
            await asyncio.sleep(5)

def initialize_last_offset_read():
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    if broker_id != leader_id:
        # get active topics
        try:
            response_topics = httpx.get(f"http://broker{leader_id}:8000/admin/v1/topics", timeout=5.0)
        except Exception:
            return 1
    
        if response_topics.status_code != 200:
            return 1    
        topics = response_topics.json()["topics"]
        for topic in topics:
            partitions = topic["partitions"]
            for partition in partitions:
                if str(broker_id) in partition["replica_brokers"]:
                    topic_partition_name = partition["id"]
                    last_offset_for_partition[topic_partition_name] = topic_partition_log.return_last_offset(topic_partition_name)

    return 0

async def election_loop():
    while True:
        if kraft.get_leader() == -1:
            await asyncio.sleep(uniform(1, 5))

            if kraft.get_voted() != -1:
                await asyncio.sleep(5)

            if kraft.get_leader() == -1:
                # .to_thread unblocks() .become_candidate() in election_loop()
                # the other option was to use httpx.AsyncClient in become_candidate()
                await asyncio.to_thread(kraft.become_candidate)
        else:
            await asyncio.sleep(1)



@app.post("/kraft/v1/fetchMetadata", status_code=200)
def fetch_metadata(body: MetadataRequest):
    broker_id = env_int("BROKER_ID", 1)
    leader_id = get_leader_id()

    if broker_id != leader_id:
        raise HTTPException(status_code=421, detail=f"leader is {leader_id}, can't accept")

    records = kraft.fetch_metadata(body.last_offset, body.max_batch_size)
    return {"records": records}

# this is similar to the _load_log_data function
async def metadata_replication_loop():
    metadata_last_offset = -1
    while True:
        broker_id = env_int("BROKER_ID", 1)
        leader_id = get_leader_id()

        if broker_id != leader_id and leader_id != -1:
            try:
                resp = httpx.post(
                    f"http://broker{leader_id}:8000/kraft/v1/fetchMetadata",
                    json={
                        "last_offset": metadata_last_offset,
                        "last_offset_epoch": -1,
                        "max_batch_size": 128,
                        "follower_broker_id": str(broker_id),
                    },
                    timeout=5.0,
                )
                if resp.status_code == 200:
                    records = resp.json().get("records", [])
                    if records:
                        kraft.apply_metadata_records(records)
                        metadata_last_offset = records[-1]["offset"]
                        
                        # new partition folders for any new topics
                        for r in records:
                            if r["action"] == "create-topic":
                                topic_partition_log.create_folder_topic_partition(
                                    r["payload"]["topic_name"],
                                    r["payload"]["partition_count"],
                                )
            except Exception:
                pass

        await asyncio.sleep(1)

@app.on_event("startup")
async def schedule_periodic():
    initialize_last_offset_read()

    loop = asyncio.get_event_loop()
    loop.create_task(election_loop())
    loop.create_task(background_loop())
    loop.create_task(metadata_replication_loop())