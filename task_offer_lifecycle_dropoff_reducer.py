#!/usr/bin/env python3
"""Task Offer Lifecycle Dropoff Reducer

Diagnoses where network task offers lose operator response before
they become no-response refusals. Models the full event trail from
offer generation through delivery, view, acceptance, expiry, refusal,
submission, and cancellation. Produces deterministic JSON for Task
Node scoring integrity review.

No external dependencies. Run directly:
python3 task_offer_lifecycle_dropoff_reducer.py
"""

import json
from enum import Enum
from typing import Any, Dict, List


OFFER_LIFECYCLE_CASES = [
    {
        "offer_id": "OFR-001",
        "operator_id": "OP-ALPHA",
        "task_id": "Task-T01",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-20T10:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-20T10:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-20T10:05:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-20T10:10:00Z"},
            {"event": "submitted", "timestamp": "2026-04-21T14:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-002",
        "operator_id": "OP-ALPHA",
        "task_id": "Task-T02",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-22T08:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-22T08:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-22T08:03:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-22T08:07:00Z"},
        ],
    },
    {
        "offer_id": "OFR-003",
        "operator_id": "OP-BETA",
        "task_id": "Task-T03",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-18T12:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-18T12:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-18T12:30:00Z"},
            {"event": "expired",   "timestamp": "2026-04-19T12:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-004",
        "operator_id": "OP-BETA",
        "task_id": "Task-T04",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-19T09:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-19T09:00:05Z"},
            {"event": "expired",   "timestamp": "2026-04-20T09:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-005",
        "operator_id": "OP-GAMMA",
        "task_id": "Task-T05",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-21T14:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-006",
        "operator_id": "OP-GAMMA",
        "task_id": "Task-T06",
        "task_scope_quality": "ambiguous",
        "events": [
            {"event": "generated", "timestamp": "2026-04-22T11:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-22T11:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-22T11:20:00Z"},
            {"event": "refused",   "timestamp": "2026-04-22T11:25:00Z"},
        ],
    },
    {
        "offer_id": "OFR-007",
        "operator_id": "OP-DELTA",
        "task_id": "Task-T07",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-23T08:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-23T08:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-23T08:10:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-23T08:15:00Z"},
            {"event": "cancelled", "timestamp": "2026-04-23T09:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-008",
        "operator_id": "OP-DELTA",
        "task_id": "Task-T08",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-24T10:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-24T10:00:05Z"},
            {"event": "expired",   "timestamp": "2026-04-25T10:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-009",
        "operator_id": "OP-EPSILON",
        "task_id": "Task-T09",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-25T16:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-25T16:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-26T10:00:00Z"},
            {"event": "expired",   "timestamp": "2026-04-26T16:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-010",
        "operator_id": "OP-EPSILON",
        "task_id": "Task-T09",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-26T17:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-26T17:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-26T17:05:00Z"},
            {"event": "refused",   "timestamp": "2026-04-26T17:10:00Z"},
        ],
    },
    {
        "offer_id": "OFR-011",
        "operator_id": "OP-ZETA",
        "task_id": "Task-T10",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-20T15:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-20T15:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-20T15:10:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-20T15:20:00Z"},
            {"event": "submitted", "timestamp": "2026-04-21T18:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-012",
        "operator_id": "OP-ZETA",
        "task_id": "Task-T11",
        "task_scope_quality": "ambiguous",
        "events": [
            {"event": "generated", "timestamp": "2026-04-23T09:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-23T09:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-23T09:15:00Z"},
            {"event": "refused",   "timestamp": "2026-04-23T09:20:00Z"},
        ],
    },
    {
        "offer_id": "OFR-013",
        "operator_id": "OP-ETA",
        "task_id": "Task-T12",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-24T13:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-014",
        "operator_id": "OP-ETA",
        "task_id": "Task-T13",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-25T08:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-25T08:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-25T08:45:00Z"},
            {"event": "expired",   "timestamp": "2026-04-26T08:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-015",
        "operator_id": "OP-ALPHA",
        "task_id": "Task-T14",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-25T07:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-25T07:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-25T07:08:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-25T07:12:00Z"},
            {"event": "submitted", "timestamp": "2026-04-26T12:00:00Z"},
        ],
    },
    {
        "offer_id": "OFR-016",
        "operator_id": "OP-BETA",
        "task_id": "Task-T15",
        "task_scope_quality": "ambiguous",
        "events": [
            {"event": "generated", "timestamp": "2026-04-24T14:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-24T14:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-24T14:30:00Z"},
            {"event": "refused",   "timestamp": "2026-04-24T14:35:00Z"},
        ],
    },
    {
        "offer_id": "OFR-017",
        "operator_id": "OP-GAMMA",
        "task_id": "Task-T16",
        "task_scope_quality": "clear",
        "events": [
            {"event": "generated", "timestamp": "2026-04-26T09:00:00Z"},
            {"event": "delivered", "timestamp": "2026-04-26T09:00:05Z"},
            {"event": "viewed",    "timestamp": "2026-04-26T09:10:00Z"},
            {"event": "accepted",  "timestamp": "2026-04-26T09:15:00Z"},
            {"event": "cancelled", "timestamp": "2026-04-26T10:30:00Z"},
        ],
    },
]


OPERATOR_CONTEXT = {
    "OP-ALPHA":   {"active_concurrent_offers": 1, "cooldown_until": None},
    "OP-BETA":    {"active_concurrent_offers": 2, "cooldown_until": None},
    "OP-GAMMA":   {"active_concurrent_offers": 1, "cooldown_until": None},
    "OP-DELTA":   {"active_concurrent_offers": 4, "cooldown_until": None},
    "OP-EPSILON": {"active_concurrent_offers": 1, "cooldown_until": "2026-04-28T00:00:00Z"},
    "OP-ZETA":    {"active_concurrent_offers": 1, "cooldown_until": None},
    "OP-ETA":     {"active_concurrent_offers": 2, "cooldown_until": None},
}


class LifecycleClass(str, Enum):
    DELIVERY_GAP = "delivery_gap"
    DUPLICATE_OFFER = "duplicate_offer"
    COOLDOWN_CONFLICT = "cooldown_conflict"
    OVERLOAD_RISK = "overload_risk"
    POST_ACCEPTANCE_DROPOFF = "post_acceptance_dropoff"
    AMBIGUOUS_SCOPE = "ambiguous_scope"
    STALE_OFFER_WINDOW = "stale_offer_window"
    NO_RESPONSE_RISK = "no_response_risk"
    CLEAN_SUBMITTED = "clean_submitted"
    CLEAN_ACCEPTED = "clean_accepted"


class RepairAction(str, Enum):
    VERIFY_NOTIFICATION_PIPELINE = "verify-notification-pipeline"
    DEDUPLICATE_BEFORE_DISPATCH = "deduplicate-offer-before-dispatch"
    DEFER_POST_COOLDOWN = "defer-offer-post-cooldown"
    REDISTRIBUTE_OFFERS = "redistribute-to-available-operators"
    INVESTIGATE_DROPOFF = "investigate-post-acceptance-dropoff"
    CLARIFY_TASK_SCOPE = "clarify-task-scope-before-reoffer"
    EXTEND_OR_REBROADCAST = "extend-or-rebroadcast-offer"
    SEND_REMINDER = "send-reminder-before-expiry"
    KEEP_MONITORING = "keep-monitoring"


OVERLOAD_THRESHOLD = 3

SEVERITY_BASE = {
    LifecycleClass.DELIVERY_GAP: 90,
    LifecycleClass.DUPLICATE_OFFER: 80,
    LifecycleClass.COOLDOWN_CONFLICT: 70,
    LifecycleClass.OVERLOAD_RISK: 65,
    LifecycleClass.POST_ACCEPTANCE_DROPOFF: 60,
    LifecycleClass.AMBIGUOUS_SCOPE: 50,
    LifecycleClass.STALE_OFFER_WINDOW: 45,
    LifecycleClass.NO_RESPONSE_RISK: 40,
    LifecycleClass.CLEAN_ACCEPTED: 10,
    LifecycleClass.CLEAN_SUBMITTED: 5,
}

SEVERITY_LABEL = {
    LifecycleClass.DELIVERY_GAP: "critical",
    LifecycleClass.DUPLICATE_OFFER: "high",
    LifecycleClass.COOLDOWN_CONFLICT: "high",
    LifecycleClass.OVERLOAD_RISK: "high",
    LifecycleClass.POST_ACCEPTANCE_DROPOFF: "high",
    LifecycleClass.AMBIGUOUS_SCOPE: "medium",
    LifecycleClass.STALE_OFFER_WINDOW: "medium",
    LifecycleClass.NO_RESPONSE_RISK: "medium",
    LifecycleClass.CLEAN_ACCEPTED: "low",
    LifecycleClass.CLEAN_SUBMITTED: "low",
}

ACTION_MAP = {
    LifecycleClass.DELIVERY_GAP: RepairAction.VERIFY_NOTIFICATION_PIPELINE,
    LifecycleClass.DUPLICATE_OFFER: RepairAction.DEDUPLICATE_BEFORE_DISPATCH,
    LifecycleClass.COOLDOWN_CONFLICT: RepairAction.DEFER_POST_COOLDOWN,
    LifecycleClass.OVERLOAD_RISK: RepairAction.REDISTRIBUTE_OFFERS,
    LifecycleClass.POST_ACCEPTANCE_DROPOFF: RepairAction.INVESTIGATE_DROPOFF,
    LifecycleClass.AMBIGUOUS_SCOPE: RepairAction.CLARIFY_TASK_SCOPE,
    LifecycleClass.STALE_OFFER_WINDOW: RepairAction.EXTEND_OR_REBROADCAST,
    LifecycleClass.NO_RESPONSE_RISK: RepairAction.SEND_REMINDER,
    LifecycleClass.CLEAN_ACCEPTED: RepairAction.KEEP_MONITORING,
    LifecycleClass.CLEAN_SUBMITTED: RepairAction.KEEP_MONITORING,
}


def _event_map(offer: Dict[str, Any]) -> Dict[str, str]:
    return {e["event"]: e["timestamp"] for e in offer["events"]}


def _event_types(offer: Dict[str, Any]) -> set:
    return {e["event"] for e in offer["events"]}


def classify_offer(
    offer: Dict[str, Any],
    operator_context: Dict[str, Dict[str, Any]],
    all_offers: List[Dict[str, Any]],
) -> LifecycleClass:
    events = _event_map(offer)
    types = _event_types(offer)

    if "generated" in types and "delivered" not in types:
        return LifecycleClass.DELIVERY_GAP

    for other in all_offers:
        if (other["offer_id"] != offer["offer_id"]
                and other["operator_id"] == offer["operator_id"]
                and other["task_id"] == offer["task_id"]):
            other_events = _event_map(other)
            if ("generated" in other_events and "generated" in events
                    and other_events["generated"] < events["generated"]):
                return LifecycleClass.DUPLICATE_OFFER

    op = operator_context.get(offer["operator_id"], {})
    cooldown = op.get("cooldown_until")
    if cooldown and "generated" in events and events["generated"] < cooldown:
        return LifecycleClass.COOLDOWN_CONFLICT

    if op.get("active_concurrent_offers", 0) >= OVERLOAD_THRESHOLD:
        return LifecycleClass.OVERLOAD_RISK

    if "accepted" in types and "cancelled" in types:
        return LifecycleClass.POST_ACCEPTANCE_DROPOFF

    if (offer["task_scope_quality"] == "ambiguous"
            and ("refused" in types or "expired" in types)):
        return LifecycleClass.AMBIGUOUS_SCOPE

    if ("delivered" in types and "viewed" not in types
            and "expired" in types):
        return LifecycleClass.STALE_OFFER_WINDOW

    if ("delivered" in types and "viewed" in types
            and "expired" in types
            and "accepted" not in types and "refused" not in types):
        return LifecycleClass.NO_RESPONSE_RISK

    if "submitted" in types:
        return LifecycleClass.CLEAN_SUBMITTED

    if "accepted" in types:
        return LifecycleClass.CLEAN_ACCEPTED

    return LifecycleClass.NO_RESPONSE_RISK


def build_evidence(
    classification: LifecycleClass,
    offer: Dict[str, Any],
    operator_context: Dict[str, Dict[str, Any]],
) -> str:
    events = _event_map(offer)
    types = _event_types(offer)
    op = operator_context.get(offer["operator_id"], {})

    if classification == LifecycleClass.DELIVERY_GAP:
        return (
            f"Offer {offer['offer_id']} generated at "
            f"{events.get('generated', 'N/A')} but no delivery event recorded"
        )

    if classification == LifecycleClass.DUPLICATE_OFFER:
        return (
            f"Task {offer['task_id']} already offered to "
            f"{offer['operator_id']}; this is a later duplicate dispatch"
        )

    if classification == LifecycleClass.COOLDOWN_CONFLICT:
        return (
            f"Operator {offer['operator_id']} cooldown active until "
            f"{op.get('cooldown_until', 'N/A')}; offer generated at "
            f"{events.get('generated', 'N/A')}"
        )

    if classification == LifecycleClass.OVERLOAD_RISK:
        return (
            f"Operator {offer['operator_id']} holds "
            f"{op.get('active_concurrent_offers', 0)} concurrent offers "
            f"(threshold: {OVERLOAD_THRESHOLD})"
        )

    if classification == LifecycleClass.POST_ACCEPTANCE_DROPOFF:
        return (
            f"Operator {offer['operator_id']} accepted offer at "
            f"{events.get('accepted', 'N/A')} but cancelled at "
            f"{events.get('cancelled', 'N/A')}; accepted-then-abandoned"
        )

    if classification == LifecycleClass.AMBIGUOUS_SCOPE:
        terminal = "refused" if "refused" in types else "expired"
        return (
            f"Task {offer['task_id']} scope marked ambiguous; "
            f"operator {terminal} at {events.get(terminal, 'N/A')}"
        )

    if classification == LifecycleClass.STALE_OFFER_WINDOW:
        return (
            f"Offer delivered at {events.get('delivered', 'N/A')} "
            f"but never viewed; expired at {events.get('expired', 'N/A')}"
        )

    if classification == LifecycleClass.NO_RESPONSE_RISK:
        return (
            f"Offer viewed at {events.get('viewed', 'N/A')} "
            f"but no acceptance or refusal; expired at "
            f"{events.get('expired', 'N/A')}"
        )

    if classification == LifecycleClass.CLEAN_SUBMITTED:
        return "Full lifecycle: generated -> delivered -> viewed -> accepted -> submitted"

    if classification == LifecycleClass.CLEAN_ACCEPTED:
        return f"Accepted at {events.get('accepted', 'N/A')}; awaiting submission"

    return "Unclassified lifecycle"


def compute_severity(
    classification: LifecycleClass,
    operator_context: Dict[str, Dict[str, Any]],
    offer: Dict[str, Any],
) -> float:
    base = SEVERITY_BASE.get(classification, 0)
    op = operator_context.get(offer["operator_id"], {})
    load_bonus = min(op.get("active_concurrent_offers", 0), 5) * 0.5
    return round(base + load_bonus, 2)


def reduce() -> Dict[str, Any]:
    classified: List[Dict[str, Any]] = []
    category_counts: Dict[str, int] = {}
    action_counts: Dict[str, int] = {}

    for offer in OFFER_LIFECYCLE_CASES:
        lc = classify_offer(offer, OPERATOR_CONTEXT, OFFER_LIFECYCLE_CASES)
        evidence = build_evidence(lc, offer, OPERATOR_CONTEXT)
        action = ACTION_MAP[lc]
        severity = compute_severity(lc, OPERATOR_CONTEXT, offer)
        severity_label = SEVERITY_LABEL[lc]

        entry = {
            "offer_id": offer["offer_id"],
            "operator_id": offer["operator_id"],
            "task_id": offer["task_id"],
            "classification": lc.value,
            "severity": severity_label,
            "severity_score": severity,
            "recommended_action": action.value,
            "lifecycle_evidence": evidence,
            "terminal_event": offer["events"][-1]["event"],
        }
        classified.append(entry)
        category_counts[lc.value] = category_counts.get(lc.value, 0) + 1
        action_counts[action.value] = action_counts.get(action.value, 0) + 1

    repair_queue = sorted(
        [e for e in classified if e["severity"] != "low"],
        key=lambda e: (-e["severity_score"], e["offer_id"]),
    )

    clean_count = (
        category_counts.get("clean_submitted", 0)
        + category_counts.get("clean_accepted", 0)
    )

    return {
        "total_offer_cases": len(OFFER_LIFECYCLE_CASES),
        "no_response_risk_count": category_counts.get("no_response_risk", 0),
        "delivery_gap_count": category_counts.get("delivery_gap", 0),
        "stale_offer_window_count": category_counts.get("stale_offer_window", 0),
        "overload_risk_count": category_counts.get("overload_risk", 0),
        "post_acceptance_dropoff_count": category_counts.get("post_acceptance_dropoff", 0),
        "cooldown_conflict_count": category_counts.get("cooldown_conflict", 0),
        "duplicate_offer_count": category_counts.get("duplicate_offer", 0),
        "ambiguous_scope_count": category_counts.get("ambiguous_scope", 0),
        "clean_lifecycle_count": clean_count,
        "action_counts": dict(sorted(action_counts.items())),
        "prioritized_lifecycle_repair_queue": repair_queue,
    }


if __name__ == "__main__":
    print(json.dumps(reduce(), indent=2))
