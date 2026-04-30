# Task Offer Lifecycle Dropoff Reducer

A self-contained Python reducer that diagnoses where network task offers lose operator response before they become no-response refusals.

It models the full event trail from offer generation through delivery, view, acceptance, expiry, refusal, submission, and cancellation. The output is deterministic JSON that helps Task Node separate notification failures, overload, cooldown conflicts, ambiguous scope, duplicate offers, post-acceptance abandonment, and clean lifecycle paths before rewardable work is lost.

## Usage

```bash
python3 task_offer_lifecycle_dropoff_reducer.py
```

No external dependencies. Requires Python 3.7+.

## How it works

The reducer contains 17 embedded sanitized fixture cases across 7 anonymized operators. Each offer case has an ordered event trail and operator context (concurrent offer count, cooldown status). Classification runs in priority order:

| Priority | Classification | Trigger |
|----------|---------------|---------|
| 1 | `delivery_gap` | Generated but never delivered |
| 2 | `duplicate_offer` | Same task re-offered to same operator |
| 3 | `cooldown_conflict` | Offer generated during operator cooldown |
| 4 | `overload_risk` | Operator has 3+ concurrent offers |
| 5 | `post_acceptance_dropoff` | Accepted then cancelled |
| 6 | `ambiguous_scope` | Unclear task scope led to refusal or expiry |
| 7 | `stale_offer_window` | Delivered but never viewed |
| 8 | `no_response_risk` | Viewed but no action taken before expiry |
| 9 | `clean_submitted` | Full happy path to submission |
| 10 | `clean_accepted` | Accepted, awaiting submission |

The first matching rule wins. This prevents double-counting and ensures deterministic output.

## Output fields

| Field | Description |
|-------|-------------|
| `total_offer_cases` | Number of fixture cases |
| `delivery_gap_count` | Offers never delivered |
| `duplicate_offer_count` | Duplicate dispatches |
| `cooldown_conflict_count` | Offers during cooldown |
| `overload_risk_count` | Overloaded operators |
| `post_acceptance_dropoff_count` | Accepted then abandoned |
| `ambiguous_scope_count` | Unclear scope refusals |
| `stale_offer_window_count` | Delivered but unviewed |
| `no_response_risk_count` | Viewed but expired |
| `clean_lifecycle_count` | Clean accepted + submitted |
| `action_counts` | Per-action tallies |
| `prioritized_lifecycle_repair_queue` | Sorted non-clean items with severity, evidence, and recommended action |

## Determinism

Repeated runs produce byte-identical JSON. All data is embedded. No random seeds, file I/O, or network calls.

## License

Public domain.
