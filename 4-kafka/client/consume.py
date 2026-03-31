import argparse
import json
import sys
import signal
from typing import List, Tuple

import httpx

DEFAULT_BROKERS = "1@localhost:8001,2@localhost:8002,3@localhost:8003,4@localhost:8004,5@localhost:8005"

# Asked ChatGPT for the implementation of this phrase (the ctrl+C part):
# It should print new records to the terminal when they are received until the user exits (ctrl+C).
stop = False

def signal_handler(sig, frame):
    global stop
    stop = True
    print("\nExiting...")

signal.signal(signal.SIGINT, signal_handler) 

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

def does_topic_exist(brokers, topic_name):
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
        return False
        
    topics = last_response.json()["topics"]
    topic_found = False

    topic_name_strip, partition_strip = topic_name.split("-")

    for topic in topics:
        if topic["topic_name"].startswith(topic_name_strip):
            for partition in topic["partitions"]:
                if partition["id"] == topic_name:
                    topic_found = True
                    break

    if not topic_found:
        print(json.dumps({"Detail": "Topic doesn't exist"}))
        return False
    else:
        return True
    
def consume(brokers, last_offset, topic_partition_name, max_batch_size, follower_broker_id=None):
    last_response = None
    for broker_id, broker_address in brokers:
        try:
            body = {"last_offset": last_offset, 
                    "topic_partition": topic_partition_name, 
                    "max_batch_size": max_batch_size, 
                    "follower_broker_id": follower_broker_id}
            response_post = httpx.post(f"{broker_address}/data/v1/consume", json=body, timeout=5)
            last_response = response_post
        
        except Exception as e:
            last_response = None
            continue

        if response_post.status_code == 421: 
            continue

        elif response_post.status_code == 404:
            print(json.dumps({"Detail": "Topic or the partition don't exist"}))
            return 1

        if response_post.status_code == 200:
            # record read
            break

    if last_response is None:
        print(json.dumps({"Detail": "Could not reach any broker"}))
        return 1

    return last_response

def main(): 
    parser = argparse.ArgumentParser(description="SSKafka client: consume records of a given partition")
    parser.add_argument("topic_name", help="Name of the topic")
    parser.add_argument("-s", type=str, default=100, help="The maximum batch size when consuming (100 by default)")
    parser.add_argument(
        "-b",
        type=str,
        default=DEFAULT_BROKERS,
        help=f'Broker list like "{DEFAULT_BROKERS}"',
    )
    args = parser.parse_args()
    max_batch_size = int(args.s)
    topic_name = str(args.topic_name)

    if max_batch_size < 1:
        print("Max_batch_size should be positive!")
        return 1

    try:
        brokers = parse_brokers(args.b)
    # If the broker format is wrong, for example: python produce.py mytopic -b localhost:8001
    except ValueError as e:
        print(json.dumps({"detail": str(e)}))
        return 1
    
    if not does_topic_exist(brokers, topic_name):
        return 1
    
    consumed_records = 0
    last_offset_read = -1
    # not sure whether max_batch_size is only for the consume or also that we only need to print 
    # max_batch_size. If it is the second case, the while would be:
    # while max_batch_size > consumed_records and not stop:
    while not stop:

        return_consume = consume(brokers, last_offset_read, topic_name, max_batch_size)

        if return_consume == 1:
            return 1
        
        last_offset_read = return_consume.json()["last_offset"]

        for record in return_consume.json()["records"]:
            line = f"[{record['offset']}] [{record['key']}] {record['payload']}"
            print(line)
            consumed_records += 1
    
    return 0

if __name__ == "__main__":
    raise SystemExit(main())