# NiFi Flow Destination Check

A flow can pass NiFi validation and still send invoices to the wrong host. In two disposable NiFi imports, **two of six routes went to the wrong destination**. All six processor property maps survived import unchanged. This Java CLI predicted both mistakes and identified an override for each that left the other application alone.

| Import | Billing receipt | Archive receipt | Narrowest verified override |
| --- | --- | --- | --- |
| Retain `Shared` | blue, wrong | blue | `Billing.endpoint = http://green:8000` |
| Create `Shared-copy` | green | green, wrong | `Archive.endpoint = http://blue:8000` |

Both runs also delivered to Kafka topic `invoices`. [Receipt experiment and comparison](docs/evidence.md)

## Try a blocked promotion

Use JDK 21, Maven 3.9 or later and a POSIX shell. The build downloads dependencies from Maven Central. The review runs offline.

```sh
mvn -B -ntp clean verify
./check examples/flow.json examples/inventory.json examples/policy.json
```

Expect exit **1**. The report includes the following decision and the failed shared alternative.

```json
{
  "decision": "PROPOSED",
  "proposal": {
    "context": "Billing",
    "parameter": "endpoint",
    "value": "http://green:8000"
  }
}
```

The CLI never edits a flow. Feed it a sanitized NiFi 2.13.0 versioned export, a complete destination inventory and an independently maintained policy keyed by versioned processor ID. Pass a newly captured inventory as the fourth argument to recheck the revision and contents. A rechecked proposal still exits 1 until the actual destinations match.

## Why the override belongs in Billing

```text
Shared.endpoint = blue
  ├─ Billing  → InvokeHTTP /billing    wants green
  │           → PublishKafka invoices ──→ Transport service → broker:9092
  └─ Archive  → InvokeHTTP /archive    wants blue
```

Changing `Shared` fixes Billing and breaks Archive. A direct parameter comparison cannot tell which child to override. The checker rebuilds every route and every configured property for each candidate. It refuses to recommend a change that leaves a mismatch, an unresolved sink or a side effect on another property. The Kafka service reads its owning group's context, even when the calling processor has a parameter of the same name.

## Boundaries and operation

- Review covers the initial HTTP URL with redirects disabled, or the Kafka bootstrap list and configured topic. DNS, broker metadata, routing inside an application and successful authentication remain outside the decision.
- Missing credential attestations, unavailable provider values, runtime destination expressions and ambiguous service references prevent a match. Unsupported components can block the whole review. See the [input contract, supported configurations and exit codes](docs/operation.md).
- To repeat the isolated integration after building, use `python3 lab/verify.py` with Python 3.11+ and a disposable local Linux Docker engine. Read the [isolation and image caveats](docs/evidence.md) first. Both GitHub Actions and GitLab run the receipt checks.
- For a stale report, recapture the complete inventory and start again. For an unknown route, inspect `reasons`, the owning group and the service ID. For missing classes, rerun the build from the repository root.
- `mvn clean` removes local build output. The lab removes its containers, anonymous volumes and networks on exit. Docker images and Maven dependencies stay cached.

[MIT license](LICENSE)
