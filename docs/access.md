# Access
<!-- agent-hint
covers: what a client may send and how skill and intent block lists reach OVOS
source: hivemind_ovos_agent_plugin/policy.py
generated: no
verify: python3 -c 'import re,json,pathlib;t=pathlib.Path("docs/access.md").read_text();[json.loads(b) for b in re.findall(r"^```json\n(.*?)^```",t,re.S|re.M)];[compile(b,"x","exec") for b in re.findall(r"^```python\n(.*?)^```",t,re.S|re.M)]' && grep -q 'class OVOSAgentPolicy' hivemind_ovos_agent_plugin/policy.py
see: development.md
-->

This page limits what one client can do on the OVOS device. The plugin writes the block lists of a client into its session, and OVOS applies them.

## Example

`add-client` and `list-clients` show the node id of a client. Block a skill for node id 1:

```console
$ hivemind-core blacklist-skill ovos-skill-weather.openvoiceos 1
Blacklisted 'ovos-skill-weather.openvoiceos' for kitchen
```

The change reaches a connected client within 5 seconds, with no restart. After that, each utterance of the client reaches the bus with the skill in `blacklisted_skills` of its session. The `skill.py` of the [README](../README.md#quickstart) prints that list. The list also holds the entries that the client sends in its own session.

`allow-skill` removes the entry. `blacklist-intent` and `allow-intent` do the same for an intent.

## Message types

A client sends only the message types that its credential allows. `add-client --allow <type>` sets them for a client that you add. `allow-msg` adds a type to a client that exists:

```bash
hivemind-core allow-msg recognizer_loop:utterance 1
```

A client with no type is denied on every message. A client that sends `recognizer_loop:utterance` without that permission receives `hive.policy.denied` with the code `acl_disallowed_type`. hivemind-core always does this check. You cannot remove it from the policy chain.

## The policy

The package registers `OVOSAgentPolicy` as `hivemind-ovos-agent-policy` in the `hivemind.policy` group. The default `policy.chain` of hivemind-core holds it:

```json
{
  "policy": {
    "chain": [
      {"module": "hivemind-ovos-agent-policy"}
    ]
  }
}
```

The policy reviews each bus message that a client injects, and each utterance of a `QUERY` or `CASCADE`. It does this:

1. It denies a client that is not an administrator and uses the session id `default`. hivemind-core changes that id before the chain runs, so this check is a second guard.
2. It reads `skill_blacklist` and `intent_blacklist` of the client from the database.
3. It adds each entry to `blacklisted_skills` or `blacklisted_intents` of the session.

A database error denies the message with `policy_error`. With no database, or no record of the client, the policy allows the message and adds nothing. A chain without this entry applies no block lists to `BUS` messages. A `QUERY` gets them in all cases, because the plugin runs the policy itself.

## Changes for your own policy

A policy plugin returns a verdict with a list of changes to the message. The package exports these classes:

| Class | Fields | Effect |
| :--- | :--- | :--- |
| `AddBlacklistedSkill` | `skill_id` | adds to `session["blacklisted_skills"]` once |
| `AddBlacklistedIntent` | `intent_name` | adds to `session["blacklisted_intents"]` once |
| `SetSessionField` | `key`, `value` | sets one session key |
| `SetContextField` | `path`, `value` | sets a nested key of `message.context` |
| `RewriteUtterance` | `text` | replaces the utterances of `recognizer_loop:utterance` or `ovos.utterance.handle`; ignores other types |

---
[← Message flow](message-flow.md) · [Home](index.md) · [Development →](development.md)
