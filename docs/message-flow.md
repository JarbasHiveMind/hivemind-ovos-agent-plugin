# Message flow
<!-- agent-hint
covers: how a request reaches OVOS, how a reply finds its client, and how OVOS pushes a message
source: hivemind_ovos_agent_plugin/__init__.py
generated: no
verify: python3 -c 'import re,json,pathlib;t=pathlib.Path("docs/message-flow.md").read_text();[json.loads(b) for b in re.findall(r"^```json\n(.*?)^```",t,re.S|re.M)];[compile(b,"x","exec") for b in re.findall(r"^```python\n(.*?)^```",t,re.S|re.M)]' && grep -q 'hive.send.downstream' hivemind_ovos_agent_plugin/__init__.py
see: access.md
-->

This page follows a message from a client to the skills and back.

## A request

hivemind-core does the inbound half. It runs the [policy chain](access.md), sets the session id, writes the peer id of the client into `source` and `peer`, and puts the message on the bus that the plugin gives it.

## A reply

A skill answers with `message.reply()`, which moves the peer id into `destination`. The plugin reads every message on the bus and sends a copy to each connected peer that `destination` names.

```mermaid
sequenceDiagram
    participant C as client
    participant H as hivemind-core
    participant B as OVOS bus
    participant P as this plugin
    C->>H: BUS recognizer_loop:utterance
    H->>B: source = peer id
    B-->>P: speak, destination = peer id
    P-->>C: BUS speak
```

The rules of delivery:

- `destination` is one value or a list. A peer that it does not name gets nothing.
- A message whose `source` is a connected peer is a request, and goes to no peer.
- The delivered copy has `source` set to `hive`, and the session id that the client declared.
- A peer id in `destination` with no connection is dropped, with a warning in the log.
- A message that sets `context["target_site_id"]` and names no connected peer is not delivered. Use `hive.send.downstream` for a site.

The delivery does not read the `allowed_types` of the client. That list limits only what the client sends.

Audio and other binary data do not pass through this plugin. The binary protocol of hivemind-core handles them.

## A QUERY or CASCADE

hivemind-core asks the plugin for an answer with `answer_query`. The plugin checks the [policy](access.md), puts the utterance on the bus under a session id of its own and a `query_id`, and returns each `speak` with that `query_id` as one chunk. The answer ends at `ovos.utterance.handled`, or after 10 seconds with no chunk. With no chunk the node treats the query as declined and can pass it upstream.

The query session holds the block lists of the client. It does not hold the rest of the client's session, for example its location.

Save this as `query.py`, next to the `ask.py` of the [README](../README.md#quickstart):

```python
import sys
import threading
import uuid

from hivemind_bus_client.client import HiveMessageBusClient
from hivemind_bus_client.identity import NodeIdentity
from hivemind_bus_client.message import HiveMessage, HiveMessageType
from ovos_bus_client.message import Message

client = HiveMessageBusClient(identity=NodeIdentity(app_name="demo", shared_fallback=False))
done = threading.Event()


def on_query(message):
    payload = message.payload
    while isinstance(payload, HiveMessage):
        payload = payload.payload
    if payload.msg_type == "speak":
        print("speak:", payload.data["utterance"])
    elif payload.msg_type in ("hive.query.complete", "hive.query.timeout"):
        print(payload.msg_type, payload.data.get("error", ""))
        done.set()


client.on(HiveMessageType.QUERY, on_query)
client.connect()
client.wait_for_handshake()
question = Message("recognizer_loop:utterance", {"utterances": [sys.argv[1]], "lang": "en-US"})
client.emit(HiveMessage(HiveMessageType.QUERY,
                        payload=HiveMessage(HiveMessageType.BUS, payload=question),
                        metadata={"query_id": str(uuid.uuid4())}))
done.wait(30)
client.close()
```

```console
$ python query.py "hello there"
speak: you said hello there
hive.query.complete 
```

## Push a message from OVOS

A component on the bus sends a message to a client with `hive.send.downstream`. This one answers each utterance with a notice to the client that said it:

```python
from ovos_bus_client import MessageBusClient
from ovos_bus_client.message import Message

bus = MessageBusClient()


def push(message):
    bus.emit(Message("hive.send.downstream", {
        "peer": message.context["source"],
        "msg_type": "bus",
        "payload": {"type": "mycroft.notice", "data": {"text": "the oven is ready"}, "context": {}},
    }))


bus.on("recognizer_loop:utterance", push)
bus.run_forever()
```

A client that listens for `mycroft.notice` with `on_mycroft` receives it:

```text
notice: the oven is ready
```

| Data key | Meaning |
| :--- | :--- |
| `msg_type` | required; a HiveMind message type, for example `bus`, `propagate` or `broadcast` |
| `payload` | the content; for `bus`, a serialized OVOS message |
| `peer` | the peer id to send to |
| `site_id` | the target site, on `propagate` and `broadcast` only |

`propagate` and `broadcast` go to every connected client. `escalate` is ignored. Any other type goes to `peer`. When that peer is not connected, the plugin emits `hive.client.send.error` with `error` and `peer`. With no `peer`, the message is dropped. A message with no `msg_type` raises an error and sends nothing.

Read the peer id from `message.context["source"]` of a message that the client sent. Do not build it. The node does not check that the id names the client that you mean: an old id can belong to a later connection, and that connection receives the message with no error. A `msg_type` that is not a HiveMind type raises `ValueError`.

---
[← Configuration](configuration.md) · [Home](index.md) · [Access →](access.md)
