import json
import os
import time
import httpx


class KRaft:
    def __init__(self, my_voter_id, voter_count):
        self.metadata_dir = "metadata"
        self.log_path = os.path.join(self.metadata_dir, "__cluster_metadata.log")
        self.quorum_state_path = os.path.join(self.metadata_dir, "quorum-state")
        self.my_voter_id = my_voter_id
        self.voter_count = voter_count
        os.makedirs(self.metadata_dir, exist_ok=True)

        self.state = {"topics": {}}
        self._load_metadata_log()
        self.quorum_state = self._load_quorum_state()

    def _load_metadata_log(self):
        if not os.path.exists(self.log_path):
            return

        with open(self.log_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue

                parts = line.split(" ", 3)
                if len(parts) != 4:
                    continue

                _offset, _term, action, body_json = parts
                try:
                    body = json.loads(body_json)
                except json.JSONDecodeError:
                    continue

                if action == "create-topic":
                    name = body.get("topic_name")
                    if name:
                        self.state["topics"][name] = body

                elif action == "delete-topic":
                    name = body.get("topic_name")
                    if name:
                        self.state["topics"].pop(name, None)

    def append_to_metadata_log(self, action, body):
        offset = 0
        if os.path.exists(self.log_path):
            with open(self.log_path, "r", encoding="utf-8") as f:
                offset = sum(1 for _ in f)

        term = self.quorum_state["leader_epoch"]
        record = f"{offset} {term} {action} {json.dumps(body)}\n"

        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(record)

        # aplica también al estado en memoria
        if action == "create-topic":
            self.state["topics"][body["topic_name"]] = body
        elif action == "delete-topic":
            self.state["topics"].pop(body["topic_name"], None)

    def _load_quorum_state(self):
        if not os.path.exists(self.quorum_state_path):
            # loading defaults if there is none in the quorum_state
            # feat: defaults not written to file on load
            defaults = {
                "leader_id": -1,
                "leader_epoch": 0,
                "voted_id": -1
            }
            self._persist_quorum_state(defaults)
            return defaults

        with open(self.quorum_state_path, "r") as f:
            return json.load(f)

    def _persist_quorum_state(self, quorum_state):
        with open(self.quorum_state_path, "w") as f:
            json.dump(quorum_state, f)
        

    def new_leader(self, leader_id: str, leader_epoch: int) -> bool:
        if leader_epoch < self.quorum_state["leader_epoch"]:
            return False

        self.quorum_state["leader_id"] = leader_id
        self.quorum_state["leader_epoch"] = leader_epoch
        self.quorum_state["voted_id"] = -1  # election is over so broker can vote again.

        try:
            self._persist_quorum_state(self.quorum_state)
            return True # CHECK why do they ecpect this to be a boolean
        except Exception:
            return False

    def get_voted(self): return self.quorum_state["voted_id"]
    def get_leader(self): return self.quorum_state["leader_id"]

    def vote_for_candidate(
        self, 
        candidate_epoch: int, 
        candidate_last_offset: int, 
        candidate_last_offset_epoch: int, 
        candidate_id: str
    ) -> bool:
        
        my_last_offset, my_last_epoch = self._get_last_offset_and_epoch()

        # new term = new election, reset vote
        if candidate_epoch > self.quorum_state["leader_epoch"]:
            self.quorum_state["voted_id"] = -1

        if candidate_last_offset_epoch > my_last_epoch:
            log_ok = True
        elif candidate_last_offset_epoch == my_last_epoch:
            log_ok = candidate_last_offset >= my_last_offset
        else:
            log_ok = False

        conditions = [self.quorum_state["voted_id"] == -1,
                      candidate_epoch >= self.quorum_state["leader_epoch"],
                      log_ok]

        if all(conditions):
            self.quorum_state["voted_id"] = candidate_id
            self.quorum_state["leader_epoch"] = candidate_epoch
            self._persist_quorum_state(self.quorum_state)
            return True
        return False
    

    def _get_last_offset_and_epoch(self):
        """return (last_offset, last_offset_epoch) from the metadata log."""
        last_offset = 0
        last_epoch = 0
        if os.path.exists(self.log_path):
            with open(self.log_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    parts = line.split(" ", 3)
                    if len(parts) >= 2:
                        last_offset = int(parts[0]) + 1
                        last_epoch = int(parts[1])
        return last_offset, last_epoch

    def fetch_metadata(self, last_offset, max_batch_size=128):
        records = []
        if not os.path.exists(self.log_path):
            return records

        with open(self.log_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                parts = line.split(" ", 3)
                if len(parts) != 4:
                    continue
                offset, epoch, action, body_json = parts
                offset = int(offset)
                epoch = int(epoch)
                if offset <= last_offset:
                    continue
                try:
                    payload = json.loads(body_json)
                except json.JSONDecodeError:
                    continue
                records.append({
                    "offset": offset,
                    "epoch": epoch,
                    "action": action,
                    "payload": payload,
                })
                if len(records) >= max_batch_size:
                    break
        return records

    def apply_metadata_records(self, records):
        for record in records:

            line = f"{record['offset']} {record['epoch']} {record['action']} {json.dumps(record['payload'])}\n"
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(line)

            # update state
            action = record["action"]
            payload = record["payload"]
            if action == "create-topic":
                name = payload.get("topic_name")
                if name:
                    self.state["topics"][name] = payload
            elif action == "delete-topic":
                name = payload.get("topic_name")
                if name:
                    self.state["topics"].pop(name, None)



    def become_candidate(self):
        new_epoch = self.quorum_state["leader_epoch"] + 1

        # vote for ourselves
        last_offset, last_epoch = self._get_last_offset_and_epoch()
        self.quorum_state["voted_id"] = str(self.my_voter_id)
        self.quorum_state["leader_epoch"] = new_epoch
        self._persist_quorum_state(self.quorum_state)

        votes = 1  # our own vote

        # request votes from all other brokers
        for broker_id in range(1, self.voter_count + 1):
            if broker_id == self.my_voter_id:
                continue
            try:
                resp = httpx.post(
                    f"http://broker{broker_id}:8000/kraft/v1/voteRequest",
                    json={
                        "candidate_epoch": new_epoch,
                        "last_offset": last_offset,
                        "last_offset_epoch": last_epoch,
                        "candidate_id": str(self.my_voter_id),
                    },
                    timeout=3.0,
                )
                if resp.status_code == 200 and resp.json().get("granted"):
                    votes += 1
            except Exception:
                continue

        majority = (self.voter_count // 2) + 1
        if votes >= majority:
            # we won, record ourselves as leader
            self.new_leader(str(self.my_voter_id), new_epoch)

            # notify all other brokers, retrying until they respond
            # NOTE:!! this loop is infinite while a broker is down, but followers
            # find out about the new leader only when online.
            # IMPORTANT!! a fix might be to have it stop retrying after 10 tries?
            unnotified = [b for b in range(1, self.voter_count + 1) if b != self.my_voter_id]
            while unnotified and str(self.quorum_state["leader_id"]) == str(self.my_voter_id):
                pending = []
                for broker_id in unnotified:
                    try:
                        httpx.post(
                            f"http://broker{broker_id}:8000/kraft/v1/beginQuorumEpoch",
                            json={
                                "leader_id": str(self.my_voter_id),
                                "leader_epoch": new_epoch,
                            },
                            timeout=3.0,
                        )
                    except Exception:
                        pending.append(broker_id)
                unnotified = pending
                if unnotified:
                    time.sleep(1)