import io
import json
import unittest
from contextlib import redirect_stdout
from http.client import HTTPConnection
from unittest.mock import patch

import clarke_preflight as preflight


VALIDATOR = "0x" + "Ab" * 20
PRIVATE_FIXTURE = "do-not-print-fixture"


def attribute(name, kind, value):
    return {"name": name, "type": "attr", "value": {"type": kind, "value": value}}


def labels(**values):
    fields = [{"key": key, "value": {"type": "string", "value": value}} for key, value in values.items()]
    return attribute("labels", "object", fields)


def alloy_metrics(prom=(100, 0, 0), loki=(20, 0, 0), started=1000, extra=""):
    text = [f"process_start_time_seconds {started}"]
    for component, names, values in (
        ("prometheus.remote_write.foundation", preflight.PROM_COUNTERS, prom),
        ("loki.write.foundation", preflight.LOKI_COUNTERS, loki),
    ):
        for metric, value in zip(names.values(), values):
            if value is not None:
                text.append(f'{metric}{{component_id="{component}",host="{PRIVATE_FIXTURE}"}} {value}')
    return "\n".join(text) + "\n" + extra


class PreflightTest(unittest.TestCase):
    def test_http_reads_loopback_without_proxy_or_redirect(self):
        endpoints = []

        class FakeSocket:
            def sendall(self, request):
                endpoints.append(request.splitlines()[0])

            def makefile(self, mode):
                return io.BytesIO(
                    b"HTTP/1.1 302 Found\r\nLocation: http://example.invalid/\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
                )

            def close(self):
                pass

        def connect(connection):
            self.assertEqual((connection.host, connection.port), ("127.0.0.1", 9153))
            connection.sock = FakeSocket()

        with patch.object(HTTPConnection, "connect", connect), patch.dict(
            "os.environ", {"http_proxy": "http://example.invalid:8000", "no_proxy": ""}
        ):
            self.assertIsNone(preflight.get(9153, "/health"))
        self.assertEqual(endpoints, [b"GET /health HTTP/1.1"])

    def run_preflight(self, last, *, first=None, journal_instance=VALIDATOR, route=True, extra_args=()):
        scrape = {
            "dataFlowEdgesTo": ["prometheus.remote_write.foundation"],
            "debugInfo": [{"name": "target", "type": "block", "body": [
                attribute("health", "string", "up"), labels(instance=VALIDATOR),
                attribute("url", "string", PRIVATE_FIXTURE),
            ]}],
        }
        journal = {
            "dataFlowEdgesTo": ["loki.write.foundation"] if route else ["loki.relabel.intermediate"],
            "arguments": [labels(network="clarke", instance=journal_instance),
                          attribute("path", "string", PRIVATE_FIXTURE)],
        }
        local_responses = {
            (9153, "/health"): json.dumps({"status": "healthy", "network": "clarke", "validator_address": VALIDATOR}),
            (9153, "/metrics"): 'genlayer_node_blocks_behind 2\ngenlayer_node_synced 1\n',
            (12345, "/api/v0/web/components/prometheus.scrape.genlayer_node"): json.dumps(scrape),
            (12345, "/api/v0/web/components/loki.source.journal.genlayer_clarke"): json.dumps(journal),
        }
        samples = iter((alloy_metrics() if first is None else first, last))

        def get(port, endpoint, **_):
            if (port, endpoint) == (12345, "/metrics"):
                return next(samples)
            return local_responses[port, endpoint]

        output = io.StringIO()
        with (
            patch.object(preflight, "get", side_effect=get),
            patch.object(preflight.time, "sleep"),
            patch("sys.argv", ["clarke_preflight.py", *extra_args]),
            redirect_stdout(output),
        ):
            code = preflight.main()
        self.assertNotIn(PRIVATE_FIXTURE, output.getvalue())
        self.assertNotIn(VALIDATOR, output.getvalue())
        return code, json.loads(output.getvalue())

    def test_local_pass_does_not_confirm_foundation_or_portal(self):
        code, report = self.run_preflight(
            alloy_metrics(prom=("1.105e3", 0, 0), loki=(22, 0, 0)),
            extra_args=("--foundation-metrics", "visible", "--portal-node", "unconfirmed"),
        )
        self.assertEqual(code, 0)
        self.assertEqual(report["node"]["sync"], "synced")
        self.assertEqual(report["prometheus_writer"]["counter_deltas"]["sent"], 1005)
        self.assertEqual(report["loki_writer"]["counter_deltas"]["sent"], 2)
        self.assertEqual(report["operator_reported"], {
            "foundation_metrics": "visible", "foundation_logs": "unknown", "portal_node": "unconfirmed",
        })

    def test_quiet_logs_and_absent_counter_are_inconclusive(self):
        code, report = self.run_preflight(alloy_metrics(prom=(101, 0, None)))
        self.assertEqual(code, 2)
        self.assertEqual(report["loki_writer"]["counter_deltas"]["sent"], 0)
        self.assertIsNone(report["prometheus_writer"]["counter_deltas"]["retried"])

    def test_missing_followup_scrape_cannot_pass(self):
        code, report = self.run_preflight(None)
        self.assertEqual(code, 2)
        self.assertEqual(report["alloy_scrapes"], [True, False])

    def test_loki_retry_and_case_difference_are_actionable(self):
        code, report = self.run_preflight(alloy_metrics(loki=(22, 0, 1)), journal_instance=VALIDATOR.lower())
        self.assertEqual(code, 1)
        self.assertEqual(report["source_instance_labels"], "case_differs")
        self.assertEqual(report["loki_writer"]["counter_deltas"]["retried"], 1)

    def test_writer_counters_do_not_establish_route(self):
        code, report = self.run_preflight(alloy_metrics(prom=(101, 0, 0), loki=(22, 0, 0)), route=False)
        self.assertEqual(code, 2)
        self.assertEqual(report["loki_journal_source"]["route_to_writer"], "not_observed")

    def test_reset_and_restart_do_not_create_fresh_delivery(self):
        code, report = self.run_preflight(alloy_metrics(prom=(1, 0, 0), loki=(22, 0, 0)))
        self.assertEqual(code, 2)
        self.assertIsNone(report["prometheus_writer"]["counter_deltas"]["sent"])
        code, report = self.run_preflight(alloy_metrics(prom=(101, 0, 0), loki=(22, 0, 0), started=1001))
        self.assertEqual(code, 2)
        self.assertTrue(report["loki_writer"]["alloy_restart_observed"])
        self.assertIsNone(report["loki_writer"]["counter_deltas"]["sent"])

    def test_unrelated_writer_cannot_supply_positive_delta(self):
        other = 'loki_write_sent_entries_total{component_id="loki.write.other"} 5000\n'
        code, report = self.run_preflight(alloy_metrics(prom=(101, 0, 0), extra=other))
        self.assertEqual(code, 2)
        self.assertEqual(report["loki_writer"]["counter_deltas"]["sent"], 0)

    def test_multiple_destinations_do_not_pass(self):
        extra_series = 'loki_write_sent_entries_total{component_id="loki.write.foundation",host="other"}'
        code, report = self.run_preflight(
            alloy_metrics(loki=(22, 0, 0), extra=f"{extra_series} 44\n"),
            first=alloy_metrics(extra=f"{extra_series} 40\n"),
        )
        self.assertEqual(code, 2)
        self.assertIsNone(report["loki_writer"]["counter_deltas"]["sent"])


if __name__ == "__main__":
    unittest.main()
