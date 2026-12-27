# Extending

## A fault

```python
--8<-- "examples/13_custom_fault.py"
```

Declare the impact honestly: the engine compares it with what the fault records and aborts when more happens. If the fault changes something
outside the process, call `rt.journal(...)` before the change and undo it in `withdraw`, which must return whether the original state was verified.

## A rule

```python
--8<-- "examples/14_custom_rule.py"
```

## Plugins

Packages can offer extensions through the entry point groups `wisen_sparkchaos.faults`, `.rules`, `.workloads` and `.ai_providers`. They are loaded
only by `wisen_sparkchaos.plugins.load_plugins()` or `sparkchaos --plugins`. Plugins are ordinary code with your permissions, not a sandbox. A plugin
that fails to load is reported and skipped.

## AI assistant

```python
from wisen_sparkchaos.ai import ReliabilityAssistant
from wisen_sparkchaos.config import AISettings

assistant = ReliabilityAssistant(AISettings(enabled=True, provider="anthropic"))
print(assistant.explain(result, authorized=True).summary)
review = assistant.propose_experiment([result], authorized=True)     # text plus the validator's verdict
```

It is off by default, and each call needs `authorized=True`. Results are redacted before they are sent. A proposed experiment is only text: it goes through
the same validation, planning and approval as any file. Set `ai.provider: openai` with `ai.base_url` for compatible servers.
