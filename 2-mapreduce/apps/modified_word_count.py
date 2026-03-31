def map(key: str, value: str):
    words = value.replace(",", " ").replace(".", "").replace(":", "").split()
    for word in words:
        word_lower = word.lower()
        if word_lower.startswith("t") and len(word_lower) > 3:
            yield word_lower, 1


def reduce(key: str, values: list) -> str:
    return str(len(values))


def partitioner(key: str, partition_count: int) -> str:
    hash_value = 0
    for i, char in enumerate(key):
        hash_value = (hash_value * 16777619 + ord(char)) % partition_count
    return str(hash_value)
