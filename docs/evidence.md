# Can a valid flow send records to the wrong host?

**Local trial, 23 December 2026.** Two sequential disposable Apache NiFi 2.13.0 instances, one single-node Apache Kafka 4.4.0 broker per trial and two independent HTTP collectors per trial. All four processors in each import reached native `VALID` status before scheduling. The two HTTP processors deliberately share the same display name, as do the enclosing groups.

## Reproduce

From the repository root, use a JDK 21 installation, Maven 3.9+, Python 3.11+ and a disposable Linux Docker engine with at least two CPUs, 4 GiB available memory and room for several GiB of image layers. The local run used ARM64 Linux containers. The build and initial image pulls need network access.

```sh
bash ci/verify.sh
python3 lab/verify.py
```

[The fixture](../examples/flow.json) comes from an isolated NiFi import and download. Instance identifiers were removed, HTTP redirects disabled and the Kafka polling interval shortened. [The runner](../lab/verify.py) checks its SHA-256 before importing it. It accepts no alternative flow path. Predictions come from separate invocations of the packaged CLI before import. Only the lab harness writes to a NiFi instance.

The destination already has `Shared.endpoint = http://blue:8000`. The incoming export defines the same parameter as `http://green:8000`. Billing first inherits Shared and then Fallback. Fallback points to a nonexistent host. Archive inherits Shared. The second experiment renames Shared and its incoming inheritance references to Shared-copy before import, leaving the resident Shared untouched.

## Initial receipts

| Import | Sink ID suffix | Observed destination | Graph decision |
| --- | --- | --- | --- |
| Reuse | 11 | `http://blue:8000/billing` | Mismatch |
| Reuse | 13 | `broker:9092`, `invoices` | Match |
| Reuse | 21 | `http://blue:8000/archive` | Match |
| Independent | 11 | `http://green:8000/billing` | Match |
| Independent | 13 | `broker:9092`, `invoices` | Match |
| Independent | 21 | `http://green:8000/archive` | Mismatch |

The receiving server identifies each HTTP destination. Its path identifies the synthetic sender. The harness checks the literal header `#{endpoint}` sent from `##{endpoint}`. An independent Kafka console consumer checks the payload `nifi-receipt` on the only broker's `invoices` topic. The publisher's group deliberately sets `broker = decoy:9092`. The real connection service reads `broker:9092` in Transport.

### Comparison

All three methods see the same inputs. The simpler comparisons also have the benefit of the post-import native download. The unit is a sink on the first run, with four correct and two incorrect actual routes.

| Decision method | False approvals out of 2 wrong routes | False blocks out of 4 correct routes | Unresolved out of 6 |
| --- | ---: | ---: | ---: |
| Compare each versioned processor's property map | 2 | 0 | 0 |
| Compare complete native parameter name and value maps | 1 | 2 | 0 |
| Resolve each target and check independent policy | 0 | 0 | 0 |

The first baseline approves each unchanged property map. The second approves all sinks if the exported parameter maps match. It blocks the entire reuse import and accepts the independent import. Neither baseline identifies a safe scoped edit. This comparison tests the two stated procedures with native component validation. It does not evaluate arbitrary custom analysis rules. Six observations do not establish production accuracy.

## Failure and recovery

1. After review, the harness creates a new context through the NiFi API. A fresh capture invalidates the old decision with exit 3 in each trial. The harness then repeats review against the new inventory.
2. In each imported flow, the shared edit changes two sinks and fails one policy check. The proposed local override changes only the mismatched sink.
3. The harness stops the group, submits the scoped parameter update through NiFi's asynchronous update API, waits for completion and downloads the new flow. Offline review now matches. Restarting the group delivers `/billing` to green and `/archive` to blue in both trials. The Kafka consumer reads offset 0 before correction and offset 1 afterward to avoid counting the first receipt twice.
4. For a separate unresolved case, the harness changes the stopped Billing processor to a runtime URL using NiFi Expression Language, downloads it again and checks the CLI result. Both instances produced `UNKNOWN` and no proposal. Native `RUN_ONCE` delivered `/runtime` to green in each case.

**Unresolved coverage** was 0 of 6 in the initial static comparison and 2 of 2 in the separate runtime probes. The latter are abstentions. Neither the recovery runs nor the expression probes enter the comparison table.

## Negative controls

In isolated source copies under paths containing spaces, each change below made its selected JUnit test fail. The unmodified suite passed all 22 tests. [ReviewTest](../src/test/java/routes/ReviewTest.java) contains the fixtures and assertions.

| Temporary change | Detected by |
| --- | --- |
| Disable revision comparison | `revisedOrModifiedTargetIsStale` |
| Ignore post-edit route and collateral checks | `sharedEditFailsEvenWhenItFixesTheIntendedSink` |
| Ignore changes to other properties | `nonRoutingPropertyCannotChange` |
| Reverse parent precedence | `earlierParentTakesPriorityAndNullDoesNotFallThrough` |
| Resolve aliases in the defining context | `inheritedAliasConsultsConsumerOverridesOnlyOnce` |
| Allow a service in a sibling group | `serviceUsesItsOwnGroupAndCannotBeReachedAcrossSiblings` |
| Ignore missing credential attestations | `missingCredentialAttestationAndUnknownDescriptorsBlockEveryRepair` |
| Skip resident flows | `existingGroupSharingAContextHasAVeto` rejected the absent policy target during input validation |

The first sibling-service mutation survived because the sibling lacked a usable broker address. Giving it a valid address made scope the only differentiating condition.

## Isolation and cleanup

The lab requires a trusted checkout and a local disposable engine. Do not run it on a shared production daemon. It uses digest-pinned images on an internal network with no published ports or host mounts. The NiFi API listens on loopback without TLS inside the private network namespace. A read-only, unprivileged Python container shares that namespace. The two unprivileged receivers run separately. Kafka uses plaintext on this network. NiFi is capped at 1,700 MiB with a 768 MiB maximum heap, Kafka at 900 MiB, and each Python container at 96 MiB. No real records or credentials belong in this lab.

Docker removes the labeled containers, anonymous volumes and network through the harness's cleanup block. After an interrupted daemon or hard kill, inspect `docker ps -a --filter label=routes.lab` and `docker network ls`, verify the run-specific label and remove only that run's containers and network. A timeout is a failed trial. Check available memory, image availability and processor validity before retrying. Avoid publishing raw NiFi logs or configuration directories.

### Third-party images

The pinned lab images have known vulnerabilities. Trivy 0.77.0 reported the following package findings in the ARM64 images on 23 December 2026. Counts include repeated CVEs across packages. An available fix for a package does not establish that the image supplier has released a corrected image.

| Lab image | High | Critical | Findings with fixes | Secret findings |
| --- | ---: | ---: | ---: | ---: |
| Apache NiFi 2.13.0 | 154 | 3 | 25 | 0 |
| Apache Kafka 4.4.0 | 26 | 1 | 27 | 0 |
| Python 3.13 Alpine | 9 | 0 | 9 | 0 |

Treat these as test fixtures only. Do not expose them to external traffic, mount production data or reuse these configurations for a service. Review updated vendor releases before running in a different environment. The Java CLI has a separate dependency audit in [ci/audit.sh](../ci/audit.sh). It does not redistribute or start these images.
