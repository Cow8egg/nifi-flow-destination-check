# Preparing a review

Use `./check FLOW INVENTORY POLICY [FRESH_INVENTORY]` after a clean Maven build. All arguments are paths to local JSON objects. The command writes a report on stdout and diagnostic messages on stderr. No file is written. Shell redirection creates an additional copy of the report.

## Collect the inputs

1. Download the [versioned process group](../examples/flow.json) containing all intended processors and services. Keep `flowEncodingVersion`, `flowContents` and `parameterContexts`. Retain the hierarchy, ordered parent names, versioned `identifier` fields, property descriptors, bundle coordinates and property keys. Strip instance metadata and business content. Use a throwaway export if a sanitized copy cannot preserve dependency edges.
2. Build the [destination inventory](../examples/inventory.json) from a consistent target capture. Use `contexts` keyed by name with each context's **local** parameters and its ordered `inheritedParameterContexts`. Supply a `flows` array of resident `flowContents` objects, including every other consumer and all enclosing groups. Keep service definitions under their owning groups. Set `parentGroup` to the versioned destination group ID if the incoming flow will be mounted under a resident group.
3. Supply a nonempty `revision` token that changes with the target. An identifier for a consistent release snapshot or a digest of sorted component IDs and revision numbers works. Include the contexts, resident groups, processors and services. Repeat collection if the revision changes while reading. The lab starts with an empty root, so its pre-import vector covers only contexts.
4. Set `complete` to true only after reconciling all consumers. Exclude no relevant dependency. A restricted export can omit other tenants' consumers, reporting tasks or inaccessible services. In that case withhold the attestation. The CLI cannot detect a false declaration. Supply `credentialFree` as a list of sink IDs independently verified to require no omitted authentication material, including service dependencies. Never put a credential in these files.
5. The [environment policy](../examples/policy.json) is a separate object keyed by versioned sink ID, including resident sinks. A rule contains exactly `HTTP URL` or the pair `Topic Name` and `bootstrap.servers`. Establish intended destinations independently. Copying observed values into the policy defeats the check.

Use comparable sanitized destination names across the three files. Reports include endpoint names, paths, topic names, context names, IDs, property keys, desired values and candidate replacement values. Use access controls appropriate for that metadata. Keep raw exports and reports out of repository history.

### Import modes

- In `reuse` mode, an existing same-name context retains its values. New contexts take their definitions from the incoming export. To keep the model unambiguous, every incoming local key on a reused context must already exist with matching sensitivity and the same ordered set of parents. Reconcile a different membership or inheritance plan in a separate review.
- In `independent` mode, provide an export with the final distinct names already assigned, including all references and inheritance links. A collision stops review. The checker never guesses generated names.

## What the graph verifies

Each component uses the bound context of its own group. Parameters resolve locally, then through parents in listed order, recursively. A higher-priority unavailable value shadows a lower-priority known one. Parent group placement alone does not bind a context. The parser comes from [NiFi's parameter library](https://repo.maven.apache.org/maven2/org/apache/nifi/nifi-parameter/2.13.0/). It distinguishes `#{endpoint}`, `#{'endpoint'}` and the literal `##{endpoint}`. For a merged context, a whole-value alias can refer once to another parameter in that consumer's effective scope. Chains, unverified local aliases without inheritance and runtime target expressions do not qualify for approval. See `StandardParameterContext` in the [2.13.0 framework sources](https://repo.maven.apache.org/maven2/org/apache/nifi/nifi-framework-components/2.13.0/).

| Supported NiFi 2.13.0 component | Scope |
| --- | --- |
| [InvokeHTTP](https://nifi.apache.org/components/org.apache.nifi.processors.standard.InvokeHTTP/) | Static HTTP or HTTPS URL with host, optional port and simple path. Disable redirects. Omit proxies, authentication, cookies that affect routing and dynamic header selection. Only literal `X-` extension headers are permitted as dynamic properties. |
| [PublishKafka](https://nifi.apache.org/components/org.apache.nifi.kafka.processors.PublishKafka/) | Configured topic, property-based metadata, no record reader. The connection property must identify a visible Kafka3ConnectionService by versioned ID in this group or an ancestor. The service supplies the exact ordered plaintext bootstrap list. |
| GenerateFlowFile | A synthetic source. Its configured properties participate in change detection. |

The supported profile assumes structurally valid native exports. The checker rejects duplicate identities, context cycles and unsupported service types. It does not implement service discovery by display name, automatic bundle upgrades, nested registry lookups, remote groups, external providers or arbitrary extensions. Managed and sensitive values stay unavailable. A missing policy entry or unresolved sink prevents a proposal. A valid review says nothing about reachability, ACLs, delivery guarantees, native scheduling or downstream forwarding.

The bounded search in [Bindings](../src/main/java/routes/Bindings.java) considers edits to one unambiguous reference in a mismatched property, preserving the literal prefix and suffix. For each edit, [Review](../src/main/java/routes/Review.java) constructs a fresh [Graph](../src/main/java/routes/Graph.java). It compares all sink fields and all configured properties, including provenance changes. Each trial reports the number of contexts selecting that binding, changed sinks, collateral properties and remaining violations. The proposal minimizes exposed contexts among passing trials. Ties follow deterministic traversal order. A block can mean a coordinated multi-parameter change is needed.

## Release handling

| Exit | Decision | Next action |
| --- | --- | --- |
| 0 | `MATCH` | All modeled static destinations match this snapshot. Still perform native validation and a final release-system revision check. |
| 1 | `PROPOSED` | Inspect the candidate and rejected alternatives. Recheck using a separately collected fourth file. |
| 1 | `RECHECKED` | The two inventory objects match and a fresh evaluation validated the proposal. Review the edit through the release system, recapture and rerun. |
| 1 | `BLOCKED` | Resolve unknowns or choose a different change. |
| 2 | Invalid input | Check paths, shape, version, unsupported dependencies, duplicates and size limits. |
| 3 | `STALE` | Discard the old review and start again. |

A fourth file is a declaration of freshness. Reusing an old file cannot detect drift. No target is locked. The release system must enforce revision preconditions at write time. Keep the candidate flow and policy immutable across the review.

Inputs are limited to 2 MiB each, 100 JSON nesting levels, 128 contexts, 500 components, 12,000 populated properties and 64 candidate edits. Names use ASCII letters, digits, spaces, dots, underscores or hyphens. Inputs outside this profile need a separate review.
