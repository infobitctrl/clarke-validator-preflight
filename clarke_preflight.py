#!/usr/bin/env python3
"""Read-only preflight for a Clarke validator with a dedicated Alloy pipeline."""

import argparse
import json
import re
import time
from datetime import datetime, timezone
from decimal import Decimal
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener


MAX_RESPONSE = 8 * 1024 * 1024
ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z_0-9]*)="((?:[^"\\]|\\.)*)"')
SAMPLE = re.compile(r'([\w:]+)(?:\{((?:[^"}]|"(?:[^"\\]|\\.)*")*)\})?\s+(\S+)(?:\s+\S+)?')
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?")
NODE_METRICS = ("genlayer_node_blocks_behind", "genlayer_node_synced", "genlayer_node_uptime_seconds")
ALLOY_START = "process_start_time_seconds"
PROM_COUNTERS = {
    "sent": "prometheus_remote_storage_samples_total",
    "failed": "prometheus_remote_storage_samples_failed_total",
    "retried": "prometheus_remote_storage_samples_retried_total",
}
LOKI_COUNTERS = {
    "sent": "loki_write_sent_entries_total",
    "dropped": "loki_write_dropped_entries_total",
    "retried": "loki_write_batch_retries_total",
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def get(port, path, *, accept_unavailable=False):
    # These are unauthenticated loopback ops endpoints or local SSH forwards.
    opener = build_opener(ProxyHandler({}), NoRedirect())
    try:
        response = opener.open(f"http://127.0.0.1:{port}{path}", timeout=5)
    except HTTPError as error:
        if not (accept_unavailable and error.code == 503):
            error.close()
            return None
        response = error
    except (OSError, HTTPException):
        return None
    try:
        with response:
            body = response.read(MAX_RESPONSE + 1)
        return body.decode() if len(body) <= MAX_RESPONSE else None
    except (OSError, HTTPException, UnicodeError):
        return None


def json_object(body):
    try:
        value = json.loads(body or "{}")
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def metrics(body, names):
    """Keep selected Prometheus series and their label sets in memory only."""
    result = {name: {} for name in names}
    duplicates = set()
    for line in (body or "").splitlines():
        name = re.split(r"[{ \t]", line, maxsplit=1)[0]
        if name not in result:
            continue
        match = SAMPLE.fullmatch(line)
        if not match or len(match[3]) > 50 or not NUMBER.fullmatch(match[3]):
            continue
        labels = tuple(sorted(LABEL.findall(match[2] or "")))
        if labels in result[name]:
            duplicates.add(name)
        result[name][labels] = Decimal(match[3])
    for name in duplicates:
        result[name].clear()
    return result


def only(values):
    return next(iter(values)) if len(values) == 1 else None


def node_report(port, expected_address):
    health = json_object(get(port, "/health", accept_unavailable=True))
    source = metrics(get(port, "/metrics"), NODE_METRICS)
    uptime_labels = [dict(labels) for labels in source["genlayer_node_uptime_seconds"]]
    networks = {labels["network"] for labels in uptime_labels if "network" in labels}
    if isinstance(health.get("network"), str):
        networks.add(health["network"])
    addresses = {labels.get("node") for labels in uptime_labels}
    if isinstance(health.get("validator_address"), str):
        addresses.add(health["validator_address"])
    observed_addresses = {value.lower() for value in addresses if value and ADDRESS.fullmatch(value)}
    observed_address = only(observed_addresses)
    expected_address = expected_address.lower() if expected_address else observed_address

    behind = only(source["genlayer_node_blocks_behind"].values())
    if behind is None and type(health.get("blocksBehind")) is int:
        behind = Decimal(health["blocksBehind"])
    blocks_behind = int(behind) if behind is not None and 0 <= behind == behind.to_integral_value() else None
    synced = only(source["genlayer_node_synced"].values())
    sync = {Decimal(1): "synced", Decimal(0): "not_synced"}.get(synced, "unknown")
    if sync == "unknown" and blocks_behind == 0:
        sync = "synced"

    health_status = health.get("status")
    known_health = ("healthy", "suspect", "warning", "degraded", "unavailable")
    network = "clarke" if networks == {"clarke"} else "mismatch" if networks else "unknown"
    identity = "unknown"
    if observed_addresses and expected_address:
        identity = "matches" if observed_addresses == {expected_address} else "mismatch"
    elif len(observed_addresses) > 1:
        identity = "mismatch"
    result = {
        "network": network,
        "validator_identity": identity,
        "health": health_status if health_status in known_health else "unknown",
        "sync": sync,
        "blocks_behind": blocks_behind,
    }
    if "mismatch" in (network, identity) or sync == "not_synced" or health_status in known_health[1:]:
        result["status"] = "attention"
    elif network == "clarke" and identity == "matches" and health_status == "healthy" and sync == "synced":
        result["status"] = "pass"
    else:
        result["status"] = "inconclusive"
    return result, expected_address


def alloy_statement(body, name, kind):
    for statement in body if isinstance(body, list) else ():
        if isinstance(statement, dict) and statement.get("name") == name and statement.get("type") == kind:
            yield statement


def alloy_value(body, name, kind):
    statement = only(list(alloy_statement(body, name, "attr"))) or {}
    value = statement.get("value")
    if isinstance(value, dict) and value.get("type") == kind:
        return value.get("value")
    return None


def pipeline_report(port, component, writer, expected_address, *, scrape):
    payload = json_object(get(port, f"/api/v0/web/components/{component}"))
    edges = payload.get("dataFlowEdgesTo")
    direct_route = isinstance(edges, list) and writer in edges

    if scrape:
        targets = list(alloy_statement(payload.get("debugInfo"), "target", "block"))
        details = (only(targets) or {}).get("body")
        target_health = alloy_value(details, "health", "string")
    else:
        details = payload.get("arguments")
        target_health = None

    fields = alloy_value(details, "labels", "object")
    labels = {}
    for field in fields if isinstance(fields, list) else ():
        if not isinstance(field, dict) or field.get("key") not in ("instance", "network"):
            continue
        value = field.get("value")
        if isinstance(value, dict) and value.get("type") == "string" and isinstance(value.get("value"), str):
            labels[field["key"]] = value["value"]

    instance = labels.get("instance")
    identity = "unknown"
    if instance and expected_address:
        identity = "matches" if instance.lower() == expected_address else "mismatch"
    network = labels.get("network")
    network_status = "clarke" if network == "clarke" else "mismatch" if network else "not_observed"
    route = "direct" if direct_route else "not_observed"
    result = {"instance": identity, "network_label": network_status, "route_to_writer": route}
    if scrape:
        result["scrape_target"] = target_health if target_health in ("up", "down") else "unknown"
    checks_pass = identity == "matches" and direct_route and (
        target_health == "up" if scrape else network_status == "clarke"
    )
    if identity == "mismatch" or network_status == "mismatch" or target_health == "down":
        result["status"] = "attention"
    else:
        result["status"] = "pass" if checks_pass else "inconclusive"
    return result, instance


def counter_delta(before, after, *, expected_single_series):
    if not before or before.keys() != after.keys() or (expected_single_series and len(before) != 1):
        return None
    if any(value < 0 or value != value.to_integral_value() for value in (*before.values(), *after.values())):
        return None
    deltas = [int(after[key]) - int(value) for key, value in before.items()]
    return sum(deltas) if min(deltas) >= 0 else None


def delivery_report(before, after, names, component):
    first_start = only(before[ALLOY_START].values())
    last_start = only(after[ALLOY_START].values())
    restarted = None if first_start is None or last_start is None else first_start != last_start
    deltas = {}
    for kind, metric in names.items():
        first, last = (
            {labels: value for labels, value in sample[metric].items() if dict(labels).get("component_id") == component}
            for sample in (before, after)
        )
        deltas[kind] = None if restarted else counter_delta(first, last, expected_single_series=(kind == "sent"))

    errors = any(delta is not None and delta > 0 for key, delta in deltas.items() if key != "sent")
    if errors:
        status = "attention"
    elif None not in deltas.values() and deltas["sent"] > 0:
        status = "pass"
    else:
        status = "inconclusive"
    return {"status": status, "alloy_restart_observed": restarted, "counter_deltas": deltas}


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node-port", type=int, default=9153, help="loopback GenLayer ops port (default: 9153)")
    parser.add_argument("--alloy-port", type=int, default=12345, help="loopback Alloy HTTP port (default: 12345)")
    parser.add_argument("--seconds", type=int, default=75, help="counter observation window, 1–300 seconds (default: 75)")
    parser.add_argument("--validator", help="expected validator address, inferred from node ops when omitted")
    components = (
        ("scrape", "prometheus.scrape", "genlayer_node"),
        ("journal", "loki.source.journal", "genlayer_clarke"),
        ("prometheus-writer", "prometheus.remote_write", "foundation"),
        ("loki-writer", "loki.write", "foundation"),
    )
    for option, prefix, default in components:
        parser.add_argument(f"--{option}", default=f"{prefix}.{default}", help=f"root component ID (default: {prefix}.{default})")
    for stream in ("metrics", "logs"):
        parser.add_argument(f"--foundation-{stream}", choices=("unknown", "visible", "not-visible"), default="unknown", help="operator-reported observation")
    parser.add_argument("--portal-node", choices=("unknown", "confirmed", "unconfirmed"), default="unknown", help="operator-reported observation")
    args = parser.parse_args()
    if not all(1 <= port <= 65535 for port in (args.node_port, args.alloy_port)):
        parser.error("ports must be between 1 and 65535")
    if not 1 <= args.seconds <= 300:
        parser.error("--seconds must be between 1 and 300")
    if args.validator and not ADDRESS.fullmatch(args.validator):
        parser.error("--validator must be a 0x-prefixed 40-hex-digit address")
    for option, prefix, _ in components:
        value = getattr(args, option.replace("-", "_"))
        if not re.fullmatch(re.escape(prefix) + r"\.[A-Za-z_][A-Za-z_0-9]*", value):
            parser.error(f"--{option} must be a root {prefix} component ID")
    return args


def main():
    args = parse_args()
    node, address = node_report(args.node_port, args.validator)
    prom_path, prom_instance = pipeline_report(args.alloy_port, args.scrape, args.prometheus_writer, address, scrape=True)
    loki_path, loki_instance = pipeline_report(args.alloy_port, args.journal, args.loki_writer, address, scrape=False)
    names = (ALLOY_START, *PROM_COUNTERS.values(), *LOKI_COUNTERS.values())
    started = datetime.now(timezone.utc)
    first = get(args.alloy_port, "/metrics")
    if first is not None:
        time.sleep(args.seconds)
    last = get(args.alloy_port, "/metrics") if first is not None else None
    before, after = metrics(first, names), metrics(last, names)
    prometheus = delivery_report(before, after, PROM_COUNTERS, args.prometheus_writer)
    loki = delivery_report(before, after, LOKI_COUNTERS, args.loki_writer)

    instance_labels = "unknown"
    if prom_path["instance"] == loki_path["instance"] == "matches":
        instance_labels = "same" if prom_instance == loki_instance else "case_differs"
    statuses = [check["status"] for check in (node, prom_path, loki_path, prometheus, loki)]
    status = "attention" if "attention" in statuses else "pass" if all(s == "pass" for s in statuses) else "inconclusive"
    if instance_labels == "case_differs":
        status = "attention"

    report = {
        "checked_at_utc": started.isoformat(timespec="seconds"),
        "sample_window_seconds": args.seconds if first is not None else None,
        "alloy_scrapes": [first is not None, last is not None],
        "local_status": status,
        "node": node,
        "prometheus_scrape_target": prom_path,
        "loki_journal_source": loki_path,
        "source_instance_labels": instance_labels,
        "prometheus_writer": prometheus,
        "loki_writer": loki,
        "operator_reported": {
            "foundation_metrics": args.foundation_metrics,
            "foundation_logs": args.foundation_logs,
            "portal_node": args.portal_node,
        },
    }
    print(json.dumps(report, indent=2))
    return {"pass": 0, "attention": 1, "inconclusive": 2}[status]


if __name__ == "__main__":
    raise SystemExit(main())
