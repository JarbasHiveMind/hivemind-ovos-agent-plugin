# Configuration
<!-- agent-hint
covers: how to point the plugin at a message bus and what it does when the bus is down
source: hivemind_ovos_agent_plugin/__init__.py:OVOSAgentProtocol.__post_init__
generated: no
verify: python3 -c 'import re,json,pathlib;t=pathlib.Path("docs/configuration.md").read_text();[json.loads(b) for b in re.findall(r"^```json\n(.*?)^```",t,re.S|re.M)];[compile(b,"x","exec") for b in re.findall(r"^```python\n(.*?)^```",t,re.S|re.M)]' && grep -q connection_timeout hivemind_ovos_agent_plugin/__init__.py
see: message-flow.md
-->

This page sets the address of the OVOS message bus and states what a client sees when the bus is away.

## Example

`~/.config/hivemind-core/server.json`, with the values that hivemind-core writes on its first start:

```json
{
  "agent_protocol": {
    "module": "hivemind-ovos-agent-plugin",
    "hivemind-ovos-agent-plugin": {
      "host": "127.0.0.1",
      "port": 8181
    }
  }
}
```

To use a bus on another machine, change `host` and `port`, then restart `hivemind-core`.

## Settings

The plugin registers as `hivemind-ovos-agent-plugin` in the `hivemind.agent.protocol` entry point group.

| Key | Default | Effect |
| :--- | :--- | :--- |
| `host` | `127.0.0.1` | host name or address of the message bus |
| `port` | `8181` | port of the message bus |
| `connection_timeout` | `10` | seconds that the start waits for the bus; a value that is not a number means 10 |

Under hivemind-core these keys come from `server.json` only. The plugin does not read the `websocket` section of `mycroft.conf`, because hivemind-core passes it a configuration. The plugin reads that section only when a program builds `OVOSAgentProtocol` with no `config` argument.

## When the bus is down

The start waits `connection_timeout` seconds, logs an error and goes on. The bus client keeps trying to connect in the background. Until it connects, a client that sends a message gets `hive.policy.denied` with the code `backend_unavailable`.

## Use the class in a program

A program that builds the protocol itself can give it a bus. The plugin then does not create or manage a connection.

```python
from ovos_bus_client import MessageBusClient

from hivemind_ovos_agent_plugin import OVOSAgentProtocol

bus = MessageBusClient(host="127.0.0.1", port=8181)
bus.run_in_thread()
bus.connected_event.wait(10)

agent = OVOSAgentProtocol(bus=bus)
print(agent.wait_for_bus(), agent.get_bus() is bus)
bus.close()
```

```text
True True
```

`get_bus()` never waits. It raises `ConnectionError` when the bus that the plugin created is not connected. `wait_for_bus()` waits for up to `connection_timeout` seconds. `OVOSProtocol` is a second name for `OVOSAgentProtocol`.

---
[← Index](index.md) · [Home](index.md) · [Message flow →](message-flow.md)
