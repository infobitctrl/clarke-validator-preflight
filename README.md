# Clarke validator telemetry preflight

Run this when a Clarke validator is syncing or serving normally but the portal still shows **Running node not confirmed**. The preflight checks node health and sync, checks the local Alloy scrape and journal labels, and samples the two Alloy writers for fresh delivery. It reports Foundation-side visibility and the portal result as operator observations.

## Run

Use Python 3.10+ on the validator host or through existing loopback SSH forwards. This version covers the Issue #72 layout with one GenLayer scrape target, a systemd journal source, and a dedicated, single-destination Alloy writer for each stream. Check the pipeline in the local Alloy UI if a writer has other inputs. The script reads HTTP GET endpoints only and prints filtered JSON. It uses no credentials and makes no service or configuration changes.

On the validator host, with the node ops and Alloy ports bound to loopback, run the preflight and save the report.

```bash
python3 clarke_preflight.py > clarke-preflight.json
```

From a workstation, forward the ports through your usual SSH account. Keep the first command running while you execute the second in another terminal. Use your own `user@validator-host` and adjust the remote ports if needed.

```bash
ssh -N -o ExitOnForwardFailure=yes \
  -L 127.0.0.1:19153:127.0.0.1:9153 \
  -L 127.0.0.1:12346:127.0.0.1:12345 user@validator-host
```

```bash
python3 clarke_preflight.py --node-port 19153 --alloy-port 12346 \
  > clarke-preflight.json
```

The observation window is 75 seconds. Use `--seconds 180` if the journal is quiet. Add `--validator` with the expected validator address to cross-check node identity. By default, the script infers the address from the node ops endpoints. For renamed Alloy components use `--scrape`, `--journal`, `--prometheus-writer`, or `--loki-writer` with the IDs shown in Alloy. The Issue #72 defaults are `prometheus.scrape.genlayer_node`, `loki.source.journal.genlayer_clarke`, `prometheus.remote_write.foundation`, and `loki.write.foundation`.

## Read the result

| Exit | Meaning | Follow-up |
| --- | --- | --- |
| `0` | Local checks passed. Both writers advanced during the sample without observed new failures, retries or drops. | Use the portal and Foundation-side visibility to check whether the validator is recognized. |
| `1` | A local check needs attention. | Look for a sync or health issue, a down scrape target, an identity or network mismatch, a case difference, or an increasing error counter. |
| `2` | A local check was inconclusive. | A quiet journal, missing counter, changed series, Alloy restart or unobserved route can produce this result. A `null` delta means the counter could not be compared. |

- Prometheus labels are read from the active scrape target. Loki labels are read from the journal source. A source comparison cannot see label changes applied later by a writer. `case_differs` means both sources identify the same address with different casing. The portal’s matching rule must be checked separately.
- The label and route checks use Alloy’s local UI API. A layout with intermediate relabeling, multiple active scrape targets or multiple destinations in one writer can be inconclusive. Inspect that path in the local Alloy UI. Alloy versions can change the UI response format.
- Use `--foundation-metrics visible`, `--foundation-logs not-visible` or `--portal-node unconfirmed` only for observations you have independently obtained. They default to `unknown` and have no effect on the local exit code.

## When the portal still shows unconfirmed

1. Recheck the node in the [GenLayer validator dashboard](https://portal.genlayer.foundation/validators/dashboard/) and record the time in UTC.
2. Send GenLayer a short summary with the sample window, validator address, exact `network` and `instance` labels as seen in Alloy, and the two writer deltas. Ask them to check the metrics and Loki streams independently and compare both against the portal’s lookup. Keep credentials, raw configuration and raw journal entries out of the report.
3. Keep the issue open until the Foundation can confirm visibility or explain the verification result. Changing label casing alone did not clear the result in BitCtrl’s test.

**Issue #72 example.** During the original investigation, BitCtrl observed 1,005 new Prometheus samples and two new Loki entries with no increase in the observed failure, retry or drop counters. GenLayer saw the metrics and reported that logs were missing from its monitoring check. The portal matched the validator to the owner wallet while it still showed the node as unconfirmed. The cause remained open. These are historical observations from the original investigation.

Run the local regression checks with `python3 -B -m unittest -v` from this directory. They use synthetic endpoint responses.

## References

- [GenLayer monitoring](https://docs.genlayer.com/validators/monitoring)
- [GenLayer node health endpoint](https://docs.genlayer.com/api-references/genlayer-node/ops/health)
- [Alloy component metrics](https://grafana.com/docs/alloy/latest/troubleshoot/component_metrics/)
- [Loki writer counters](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.write/#debug-metrics)
