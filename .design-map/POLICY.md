# AAS Design Map & Anti-Shallow Policy

`.design-map/` is the single source of truth for AAS module intent, planned work, acceptance criteria and decision history. It connects to existing contracts; it does not replace them. Maps and decision records are written in Korean for the owner. This policy, evidence `ref` and `url` values, and everything outside `.design-map/` follow the English rule in [AGENTS.md](../AGENTS.md).

## Authority

- `dev-notes/design/` holds the accepted data, storage and execution contracts. They stay authoritative and are maintained in place. Do not add new long feature specs there; plan new work as cards.
- `dev-notes/decisions/` holds the accepted decision records. Cite their numbers in a card's `adrs`. When a card and a decision or contract disagree, the decision or contract wins and the card is fixed.
- [POLICY.md](../POLICY.md) owns branches, checks and merging.

## Public content only

This repository is public. Never put private strategy names, recipes, weights, thresholds, performance, holdings, provider credentials, internal hosts or production data in cards, decisions, evidence, or a design-map hub draft. Describe strategy work by engine mechanism only. If a card cannot be written without private detail, keep that detail in private storage and leave it out of the card.

## Rules

1. **No long spec docs (`long_spec_docs: forbidden`):** Capture mechanisms and guardrails in `map.json` cards within the length limits (`scene` <= 140, bullets <= 110, `current_gap` and decision lines <= 160).
2. **Durable decisions only (`adr_mode: constitutional-only`):** Numbered records are for lasting boundaries. A new accepted decision needs an owner instruction. Routine choices go in `decisions.json`.
3. **Pre-Code Gate:** Before implementing a mapped item:
   - Confirm `dialogue` is `aligned`. Never implement while it is `needed` or an open `gate` references the item.
   - Read the card with `design-map brief <id> --agent`, or read `map.json` and any referenced `evidence/*.json` directly.
   - Map each `must_keep` line to code inside `live_paths`, and answer every `not_enough` line structurally.
   - Write failing `(test)` cases for `done_when` first, then implement.
4. **Issues are optional:** Link a GitHub issue in `issues` when one exists or is useful. A card does not need one. `design-map issue open <id> --doc "$(mktemp)"` creates one without writing a summary into the checkout.
5. **Live paths only:** Edit paths under `live_paths`. Never treat `ignore_paths` as a specification.
6. **Proof for `verified`:** Promote a card only with `proof: { commit, checked_at, evidence }` that cites a real commit and what was actually checked. Keep completed cards permanently. Tests passing does not prove provider success, restored production data, or order safety; say so when it matters.
7. **Zero drift:** Every `live_paths` entry must exist. Run `./scripts/verify-design-map` after a change; CI runs the same script in the `docs` job. Do not commit a generated `docs/DESIGN-MAP.md`.
