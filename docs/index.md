# hivemind-ovos-agent-plugin documentation
<!-- agent-hint
covers: the reading order of the docs and one line for each page
source: docs/
generated: no
verify: diff <(ls docs/*.md | grep -v index.md | xargs -n1 basename | sort) <(grep -o '([a-z0-9-]*\.md)' docs/index.md | tr -d '()' | sort -u)
see: ../README.md
-->

The plugin connects hivemind-core to an OpenVoiceOS message bus, so the skills of one OVOS device answer the clients of the server.

## Quickstart

With an OVOS message bus on `127.0.0.1:8181`:

```bash
uv pip install --prerelease=allow hivemind-core
hivemind-core listen
```

The log holds these lines, among others. They name the plugin and its policy:

```text
Agent protocol: OVOSAgentProtocol
loaded policy plugin: hivemind-ovos-agent-policy
hivemind-core service ready!
```

[The README](../README.md#quickstart) has a full round trip with a client.

## Pages

| Page | What you get there |
| :--- | :--- |
| [Configuration](configuration.md) | the bus address, the settings and what happens when the bus is down |
| [Message flow](message-flow.md) | how requests and replies travel, `QUERY`, and messages that OVOS pushes to clients |
| [Access](access.md) | what a client may send, and the skill and intent block lists |
| [Development](development.md) | tests and releases |
