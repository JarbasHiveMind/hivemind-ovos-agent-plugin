# HiveMind OVOS Agent Plugin
<!-- agent-hint
covers: what the plugin does, how to install it and one full round trip
source: hivemind_ovos_agent_plugin/__init__.py, pyproject.toml
generated: no
verify: python3 -c 'import re,json,pathlib;t=pathlib.Path("README.md").read_text();[json.loads(b) for b in re.findall(r"^```json\n(.*?)^```",t,re.S|re.M)];[compile(b,"x","exec") for b in re.findall(r"^```python\n(.*?)^```",t,re.S|re.M)]' && grep -q 'hivemind.agent.protocol' pyproject.toml
see: docs/index.md
-->

`hivemind-ovos-agent-plugin` is an agent plugin for [hivemind-core](https://github.com/JarbasHiveMind/HiveMind-core). It connects the server to an [OpenVoiceOS](https://github.com/OpenVoiceOS) message bus. Client messages go to that bus, and each reply goes back to the client that asked.

## Install

hivemind-core depends on this plugin and selects it by default. hivemind-core needs Python 3.11 or later.

```bash
uv pip install --prerelease=allow hivemind-core
```

## Quickstart

This round trip needs no OVOS installation. `ovos-messagebus` is the bus, and a short script takes the place of a skill. With OVOS running on the same machine, leave out the bus and the script.

```bash
uv pip install --prerelease=allow hivemind-core ovos-messagebus
ovos-messagebus &
```

Save this as `skill.py` and start it with `python skill.py &`:

```python
from ovos_bus_client import MessageBusClient

bus = MessageBusClient()


def answer(message):
    session = message.context["session"]
    print("blacklisted_skills:", session.get("blacklisted_skills"), flush=True)
    bus.emit(message.reply("speak", {"utterance": "you said " + message.data["utterances"][0]}))
    bus.emit(message.reply("ovos.utterance.handled"))


bus.on("recognizer_loop:utterance", answer)
bus.run_forever()
```

Add a client, save its identity, and start the node. `add-client` prints the access key and the password. `--allow` grants the message type that the client sends. A client with no grant is denied.

```bash
hivemind-core add-client --name kitchen --allow recognizer_loop:utterance
hivemind-client --app demo set-identity --key <access key> --password <password> \
    --host ws://127.0.0.1 --port 5678
hivemind-core listen
```

`listen` keeps its terminal busy, so use a second terminal for the client.

Save this as `ask.py`:

```python
import sys
import threading

from hivemind_bus_client.client import HiveMessageBusClient
from hivemind_bus_client.identity import NodeIdentity
from ovos_bus_client.message import Message

client = HiveMessageBusClient(identity=NodeIdentity(app_name="demo", shared_fallback=False))
done = threading.Event()
client.on_mycroft("speak", lambda m: print("speak:", m.data["utterance"]))
client.on_mycroft("ovos.utterance.handled", lambda m: done.set())
client.on_mycroft("hive.policy.denied", lambda m: (print("denied:", m.data["code"]), done.set()))
client.connect()
client.wait_for_handshake()
client.emit_mycroft(Message("recognizer_loop:utterance",
                            {"utterances": [sys.argv[1]], "lang": "en-US"}))
done.wait(30)
client.close()
```

```console
$ python ask.py "hello there"
speak: you said hello there
```

The script has its own identity, under `~/.config/hivemind/demo/`. The client also writes log lines, which are not shown.

## Documentation

| Page | What you get there |
| :--- | :--- |
| [Index](docs/index.md) | a start check and the reading order |
| [Configuration](docs/configuration.md) | the bus address, the settings and what happens when the bus is down |
| [Message flow](docs/message-flow.md) | how requests and replies travel, `QUERY`, and messages that OVOS pushes to clients |
| [Access](docs/access.md) | what a client may send, and the skill and intent block lists |
| [Development](docs/development.md) | tests and releases |
| [HiveMind community docs: OVOS Skills Server](https://jarbashivemind.github.io/HiveMind-community-docs/server/ovos-server/) | a server with a full OVOS install |

## License

Apache 2.0. See [LICENSE.md](LICENSE.md).

## Credits

Developed by [TigreGótico](https://tigregotico.pt) for
[OpenVoiceOS](https://openvoiceos.org).

[![NGI0 Commons Fund](./ngi.png)](https://nlnet.nl/project/OpenVoiceOS)

This project was funded through the [NGI0 Commons Fund](https://nlnet.nl/commonsfund),
a fund established by [NLnet](https://nlnet.nl) with financial support from the
European Commission's [Next Generation Internet](https://ngi.eu) programme, under
the aegis of [DG Communications Networks, Content and Technology](https://commission.europa.eu/about-european-commission/departments-and-executive-agencies/communications-networks-content-and-technology_en)
under grant agreement No [101135429](https://cordis.europa.eu/project/id/101135429).
