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

This is the `agent_protocol` block of `~/.config/hivemind-core/server.json`, with the values that hivemind-core writes on its first start:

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
| `connection_timeout` | `10` | longest wait for the bus at start, in seconds; a value that is not a number means 10 |

Under hivemind-core the plugin takes these keys from `server.json`. It does not take them from the `websocket` section of `mycroft.conf`. The plugin reads them from that section only when a program builds `OVOSAgentProtocol` with no `config` argument.

The OVOS bus client still reads `route` and `ssl` from the `websocket` section of `mycroft.conf`.

## When the bus is down

The start waits up to `connection_timeout` seconds. Then it logs an error and goes on. The bus client keeps trying to connect in the background. Until it connects, a client gets `hive.policy.denied` with the code `backend_unavailable` for a bus message or a `QUERY` that passes the policy.

## Use the class in a program

A program that builds the protocol itself can give it a bus. The plugin then does not create or manage a connection. A `FakeBus` is the exception: the plugin replaces it with a connection of its own.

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
[Home](index.md) · [Message flow →](message-flow.md)
