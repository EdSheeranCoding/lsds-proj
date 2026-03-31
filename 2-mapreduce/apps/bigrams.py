def map(key: str, value: str):
    words = value.replace(",", " ").replace(".", "").replace(":", "").split()
    words = [w.lower() for w in words]
    # creating bigrams
    for i in range(len(words) - 1):
        bigram = f"{words[i]}_{words[i+1]}"
        yield bigram, 1


def reduce(key: str, values: list) -> str:
    count = len(values)
    if count > 1:
        return str(count)
    return ""


def partitioner(key: str, partition_count: int) -> str:
    hash_value = 0
    for i, char in enumerate(key):
        hash_value = (hash_value * 16777619 + ord(char)) % partition_count
    return str(hash_value)
