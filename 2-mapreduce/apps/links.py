def map(key: str, value: str):
    for line in value.split("\n"):
        if not line.strip():
            continue
        # user agent is the last quoted string
        parts = line.split('"')
        if len(parts) >= 2:
            user_agent = parts[-2]
            yield user_agent, 1


def reduce(key: str, values: list) -> str:
    return str(len(values))


def partitioner(key: str, partition_count: int) -> str:
    hash_value = 0
    for i, char in enumerate(key):
        hash_value = (hash_value * 16777619 + ord(char)) % partition_count
    return str(hash_value)
