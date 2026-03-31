import argparse
import json
import sys
from typing import List, Tuple
import hashlib

import httpx


DEFAULT_BROKERS = "1@localhost:8001,2@localhost:8002,3@localhost:8003,4@localhost:8004,5@localhost:8005"

def parse_brokers(raw: str) -> List[Tuple[str, str]]:
    # input is: "1@localhost:8001,2@localhost:8002"
    brokers: List[Tuple[str, str]] = []
    # split each broker
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "@" not in item:
            raise ValueError(f"Invalid broker format: {item}. Expected like 1@localhost:8001")
        
        broker_id, hostport = item.split("@", 1)
        brokers.append((broker_id.strip(), f"http://{hostport.strip()}"))
    return brokers

def get_n_partitions(brokers, topic_name):
    last_response = None

    for broker_id, broker_address in brokers:
        # to know the number of partitions:
        try:
            url = f"{broker_address}/admin/v1/topics"
            response_get = httpx.get(url, timeout=5)
            last_response = response_get
        
        except Exception as e:
            last_response = None
            continue

        if response_get.status_code == 421: 
            continue

        if response_get.status_code == 200:
            break

    if last_response is None:
        print(json.dumps({"Detail": "Could not reach any broker"}))
        return None
        
    topics = last_response.json()["topics"]
    partitions = 0
    topic_found = False

    for topic in topics:
        if topic["topic_name"] == topic_name:
            partitions = len(topic["partitions"])
            topic_found = True
            break

    if not topic_found:
        print(json.dumps({"Detail": "Topic doesn't exist"}))
        return None
    else:
        return partitions
    
def produce(brokers, key, payload, topic_partition_name, acks):
    last_response = None
    for broker_id, broker_address in brokers:
        try:
            body = {"key": key, 
                    "payload": payload, 
                    "topic_partition": topic_partition_name, 
                    "acks": acks}
            response_post = httpx.post(f"{broker_address}/data/v1/produce", json=body, timeout=5)
            last_response = response_post
        
        except Exception as e:
            last_response = None
            continue

        if response_post.status_code == 421: 
            continue

        elif response_post.status_code == 404:
            print(json.dumps({"Detail": "Topic or the partition don't exist"}))
            return 1

        if response_post.status_code == 204:
            # record stored
            break

    if last_response is None:
        print(json.dumps({"Detail": "Could not reach any broker"}))
        return 1
    return 0

def main(): 
    parser = argparse.ArgumentParser(description="SSKafka client: produce a record")
    parser.add_argument("topic_name", help="Name of the topic")
    parser.add_argument("-a", type=str, default="all", help=" all if all brokers must acknowledge storing the record or 1 if it is fire and forget (all by default)")
    parser.add_argument(
        "-b",
        type=str,
        default=DEFAULT_BROKERS,
        help=f'Broker list like "{DEFAULT_BROKERS}"',
    )
    args = parser.parse_args()
    acks = str(args.a)
    topic_name = str(args.topic_name)

    try:
        brokers = parse_brokers(args.b)
    # If the broker format is wrong, for example: python produce.py mytopic -b localhost:8001
    except ValueError as e:
        print(json.dumps({"detail": str(e)}))
        return 1
    
    partitions = get_n_partitions(brokers, topic_name)
    if partitions is None:
        return 1
    
    while True:
        try:
            key = input("Key: ")
        # Sometimes stdin ends with Ctrl+D (EOF)
        except EOFError:
            return 0
        
        if key == "":
            return 0
        
        payload = input("Payload: ")

        # we were using the partitioning of below, but most of the messages where being hashed
        # to the same partition, leaving partitions very unbalanced
        # ChatGPT suggested to use the key hash (we have never used this library)
        
        # partition = (abs(hash(key)) % partitions)+1

        # After trying with this other implementation, i don't think it is much better
        key_hash = int(hashlib.md5(key.encode()).hexdigest(), 16)
        partition = (key_hash % partitions) + 1

        topic_partition_name = f"{topic_name}-{partition}"

        return_produce = produce(brokers, key, payload, topic_partition_name, acks)

        if return_produce == 1:
            return 1
        
        print("> OK")
        print(f"Stored record in partition {partition}")

if __name__ == "__main__":
    raise SystemExit(main())