# Domain Docs

How engineering skills read this repo's domain documentation before exploring code.

## Before exploring, read these

- **`GLOSSARY.md`** at the repo root, or **`GLOSSARY-MAP.md`** if it exists. Read each glossary relevant to the topic.
- **`docs/adr/`**: Read ADRs that touch the area you plan to change.

If any file does not exist, proceed silently. Do not flag its absence or suggest creating it upfront. `/domain-modeling` creates these files only when terms or decisions crystallize.

## File structure

Single-context repo:

```text
/
├── GLOSSARY.md
├── docs/adr/
│   ├── 0001-three-layer-compatibility.md
│   └── 0002-opt-in-read-cache-for-direct-sql-safety.md
└── pkg/
```

## Use the glossary's vocabulary

Use the exact terms in `GLOSSARY.md` across issue titles, refactors, hypotheses, and tests. Do not drift to avoided synonyms.

If a needed concept is missing from the glossary, reconsider your phrasing or note the gap for `/domain-modeling`.

## Flag ADR conflicts

If your proposal contradicts an existing ADR, call it out directly instead of overriding it silently:

> _Contradicts ADR-0001 (three-layer compatibility), but worth reopening because…_
