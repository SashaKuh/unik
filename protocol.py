import json

def encode_message(obj: dict) -> bytes:
    return (json.dumps(obj, separators=(",",":")) + "\n").encode("utf-8")


def decode_messages(data: bytes):
    text = data.decode("utf-8")
    parts = text.split("\n")
    messages = []
    for p in parts[:-1]:
        if not p:
            continue
        try:
            messages.append(json.loads(p))
        except json.JSONDecodeError:
            continue
    remainder = parts[-1].encode("utf-8")
    return messages, remainder

