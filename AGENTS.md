# AGENTS.md: hivemind-ovos-agent-plugin

The agent protocol of hivemind-core for OpenVoiceOS. It puts client messages on an OVOS message bus and returns the replies. It also registers the OVOS admission policy.

## Map

- `hivemind_ovos_agent_plugin/__init__.py`: `OVOSAgentProtocol` (bus connection, delivery to peers, `QUERY` answers).
- `hivemind_ovos_agent_plugin/policy.py`: `OVOSAgentPolicy` and the message changes.
- `tests/`: unit tests; `tests/e2e/` and `tests/test_e2e_policy.py` run a node or an OVOS instance in process.
- `docs/`: start at `docs/index.md`.

## Set up and test

Use your own venv in the clone, never a shared one.

```bash
uv venv && uv pip install --prerelease=allow -e ".[test]"
.venv/bin/pytest tests/
```

## Rules

- A reply reaches only the peers that its `destination` names. Test any change to `handle_internal_mycroft` for isolation between clients.
- A message whose `source` is a connected peer is a request and is never delivered.
- `handle_internal_mycroft` runs for every bus message. Add no blocking call and build no logger per call.
- Other threads change `self.clients`. Iterate over a copy and read one peer with `.get()`.
- `get_bus()` never waits. It raises `ConnectionError` when the bus of the plugin is not connected.
- The plugin manages only a bus that it created. A bus that the caller passes stays the caller's. A `FakeBus` counts as no bus.
- `OVOSAgentPolicy.review` denies when the database raises. Keep it closed.
- Add no HiveMind message type and no solver code.

## Contributions

- Open a draft pull request against `dev`. Use conventional commits, with `feat:` only for a capability that a user can see.
- Dependencies are floor pins in `pyproject.toml`, with no lock file and no install from git.
- Do not edit `version.py` or `CHANGELOG.md`.
- A regression test fails without the fix and passes with it.
- An agent opens every pull request and issue with a line that names its model and says that no person reviewed the text.
