# Development
<!-- agent-hint
covers: how to test the plugin and how releases are made
source: pyproject.toml, .github/workflows/
generated: no
verify: python3 -c 'import re,json,pathlib;t=pathlib.Path("docs/development.md").read_text();[json.loads(b) for b in re.findall(r"^```json\n(.*?)^```",t,re.S|re.M)];[compile(b,"x","exec") for b in re.findall(r"^```python\n(.*?)^```",t,re.S|re.M)]' && grep -q 'ovoscope' pyproject.toml
see: index.md
-->

This page is for a change to the plugin itself.

## Tests

```bash
git clone https://github.com/JarbasHiveMind/hivemind-ovos-agent-plugin
cd hivemind-ovos-agent-plugin
uv venv
uv pip install --prerelease=allow -e ".[test]"
.venv/bin/pytest tests/
```

@@TESTS@@

The tests need no running OVOS and no running node. The `test` extra brings `hivescope`, `ovoscope`, `ovos-core` and a test skill for the end-to-end tests.

## Branches and releases

Open a pull request against `dev`. A merge to `dev` publishes an alpha to PyPI and proposes the stable release. A push to `master` publishes a stable release. The workflows write `version.py`.

---
[← Access](access.md) · [Home](index.md)
