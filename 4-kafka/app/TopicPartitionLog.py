import json
import os
import shutil


class TopicPartitionLog:
    def __init__(self):
        self.data_dir = "data"
        os.makedirs(self.data_dir, exist_ok=True)
    
    def create_folder_topic_partition(self, topic_name, partition_count):
        '''
        /data
            topic1-1
                00000000000000000000.log
            topic1-2
                00000000000000000000.log
            topic1-3
                00000000000000000000.log
            anothertopic-1
                00000000000000000000.log
        '''
        # creates the directory and file for that given topic and partition
        for i in range(1, partition_count+1):
            partition_dir = os.path.join(self.data_dir, f"{topic_name}-{i}")
            os.makedirs(partition_dir, exist_ok=True)

            topic_partition_log = os.path.join(partition_dir, "00000000000000000000.log")
            # if file doesn't exist, create it "blank"
            
            if not os.path.exists(topic_partition_log):
                open(topic_partition_log, "w", encoding="utf-8")
        return
    
    def delete_topic_partition_log(self, topic_name):
        # we look at all the folders and find the one to delete
        for folder in os.listdir(self.data_dir):
            if folder.startswith(f"{topic_name}-"):
                partition_dir = os.path.join(self.data_dir, folder)
                if os.path.exists(partition_dir):
                    shutil.rmtree(partition_dir)
        return
    
    def append_record(self, key, body, topic_name_partition):
        # Each line contains an offset, key and a body, separated by a pace
        # For example:
        # 0 key1 this is the first message i sent!
        
        offset = 0
        partition_dir = os.path.join(self.data_dir, topic_name_partition)
        topic_partition_log = os.path.join(partition_dir, "00000000000000000000.log")
        
        if os.path.exists(partition_dir):
            with open(topic_partition_log, "r", encoding="utf-8") as f:
                offset = sum(1 for _ in f)
        
        record = f"{offset} {key} {body}\n"

        with open(topic_partition_log, "a", encoding="utf-8") as f:
            f.write(record)
        return
    
    def consume_record(self, last_offset, topic_name_partition, max_batch_size):
        partition_dir = os.path.join(self.data_dir, topic_name_partition)
        topic_partition_log = os.path.join(partition_dir, "00000000000000000000.log")

        records = []
        # the last offset read and returned (-1 if the partition is empty)
        last_offset_read = -1

        if not os.path.isfile(topic_partition_log):
            return records, -1
        
        with open(topic_partition_log, "r", encoding="utf-8") as f:
            # max_batch_size, the maximum number of records to return
            for line in f:
                # so we get the offset, the key, and everything else, which can be a line, json, etc
                offset, key, payload = line.strip().split(" ", 2)
                
                offset = int(offset)

                # last_offset, read records with offset greater than this one 
                # (-1 to read a partition from the beggining)
                if offset > last_offset:
                    record = {
                        "offset": int(offset),
                        "key": key,
                        "payload": payload
                        }
                    
                    records.append(record)
                    last_offset_read = offset

                    if len(records) >= max_batch_size and max_batch_size != -1:
                        break
        # before, if no new records were added, it returned -1 as last offset, which is wrong
        if not records:
            return [], last_offset

        # return records + last offset read 
        return records, last_offset_read

    def replicate_records(self, records, topic_partition):
        partition_dir = os.path.join(self.data_dir, topic_partition)
        topic_partition_log = os.path.join(partition_dir, "00000000000000000000.log")

        if not os.path.exists(partition_dir):
            os.makedirs(partition_dir)
        
        last_offset = 0
        with open(topic_partition_log, "a", encoding="utf-8") as f:
            for record in records:
                f.write(f"{record['offset']} {record['key']} {record['payload']}\n")
                last_offset = record["offset"]

        return last_offset
    
    def return_last_offset(self, topic_name_partition):
        partition_dir = os.path.join(self.data_dir, topic_name_partition)
        topic_partition_log = os.path.join(partition_dir, "00000000000000000000.log")

        # the last offset read and returned (-1 if the partition is empty)
        last_offset_read = -1

        if not os.path.isfile(topic_partition_log):
            return -1
        
        with open(topic_partition_log, "r", encoding="utf-8") as f:
            for line in f:
                offset, key, payload = line.strip().split(" ", 2)
                
                offset = int(offset)
                last_offset_read = offset
        
        return last_offset_read