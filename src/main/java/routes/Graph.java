package routes;

import static routes.Bindings.*;
import static routes.Input.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.util.*;

/** One fresh traversal of the supplied promotion and every resident flow. */
final class Graph {
  static final String HTTP = "org.apache.nifi.processors.standard.InvokeHTTP";
  static final String KAFKA = "org.apache.nifi.kafka.processors.PublishKafka";
  static final String SERVICE = "org.apache.nifi.kafka.service.Kafka3ConnectionService";
  static final String GENERATOR = "org.apache.nifi.processors.standard.GenerateFlowFile";
  static final String URL = "HTTP URL",
      TOPIC = "Topic Name",
      BROKERS = "bootstrap.servers",
      LINK = "Kafka Connection Service";

  record Component(String id, String group, String context, String type, JsonNode json) {
    JsonNode properties() {
      return map(json, "properties");
    }

    String raw(String key) {
      return properties().path(key).textValue();
    }

    boolean compatible(String artifact) {
      var bundle = json.path("bundle");
      return bundle.path("version").asText().equals("2.13.0")
          && bundle.path("artifact").asText().equals(artifact)
          && bundle.path("group").asText().equals("org.apache.nifi");
    }
  }

  record Property(String component, String key) {}

  record Field(
      String owner,
      String group,
      String context,
      List<Origin> origins,
      String target,
      String expected) {}

  record Route(
      String component,
      String group,
      String type,
      Map<String, Field> fields,
      String status,
      Set<String> reasons) {}

  final Bindings bindings;
  final Map<String, Route> routes = new TreeMap<>();
  final Map<Property, Value> values = new LinkedHashMap<>();
  final Set<Edit> candidates = new LinkedHashSet<>();
  final Set<Property> mismatches = new HashSet<>();
  private final Map<String, Component> nodes = new TreeMap<>();
  private final Map<String, String> parents = new HashMap<>();
  private final Set<String> ids = new HashSet<>();
  private final Set<String> credentialsVerified = new HashSet<>();
  private final Set<String> services = new HashSet<>();
  private final JsonNode policy;

  Graph(JsonNode flow, JsonNode inventory, JsonNode policy, Edit edit) {
    require(flag(inventory, "complete"), "full destination coverage required");
    require(
        flow.path("flowEncodingVersion").asText().equals("1.0"), "expected encoding version 1.0");
    for (String section : List.of("reportingTasks", "parameterProviders", "remoteProcessGroups")) {
      require(
          inventory.path(section).isEmpty() && flow.path(section).isEmpty(),
          "unsupported dependency in " + section);
    }
    require(
        inventory.path("controllerServices").isEmpty(), "locate services in their owning groups");
    this.policy = policy;
    bindings = new Bindings(flow, inventory, edit);
    for (var key : list(inventory, "credentialFree")) credentialsVerified.add(name(key));
    for (var group : list(inventory, "flows")) visit(group, null, map(inventory, "contexts"), true);
    String parent =
        inventory.hasNonNull("parentGroup") ? name(inventory.path("parentGroup")) : null;
    require(parent == null || parents.containsKey(parent), "unknown destination group");
    visit(map(flow, "flowContents"), parent, map(flow, "parameterContexts"), true);
    for (var c : nodes.values()) {
      if (services.contains(c.id)) {
        require(
            c.type.equals(SERVICE) && c.compatible("nifi-kafka-3-service-nar"),
            "unsupported controller service");
      }
      for (var entry : c.properties().properties()) {
        if (entry.getValue().isNull()) continue;
        require(entry.getValue().isTextual(), "property must be a string or null");
        require(values.size() < 12000, "too many properties");
        values.put(
            new Property(c.id, entry.getKey()),
            bindings.resolve(c.context, entry.getValue().textValue()));
      }
    }
    for (var c : nodes.values()) {
      if (services.contains(c.id)) {
        var problems = new HashSet<String>();
        checkProperties(c, problems);
        // Even a disconnected service may depend on a binding under review.
        boolean referenced = nodes.values().stream().anyMatch(n -> c.id.equals(n.raw(LINK)));
        require(referenced || problems.isEmpty(), "unverifiable service dependency");
        continue;
      }
      if (c.type.equals(GENERATOR) && c.compatible("nifi-standard-nar")) {
        var problems = new HashSet<String>();
        checkProperties(c, problems);
        require(problems.isEmpty(), "unsupported generator dependency");
        continue;
      }
      routes.put(c.id, evaluate(c));
    }
    require(!routes.isEmpty(), "no sinks in snapshot");
    require(
        policy.isObject()
            && policy.properties().stream().allMatch(e -> routes.containsKey(e.getKey())),
        "policy references an absent sink");
    require(candidates.size() <= 64, "too many candidate edits, split the promotion");
  }

  private void visit(JsonNode group, String parent, JsonNode declared, boolean top) {
    String groupId = id(group);
    require(ids.add(groupId), "duplicate versioned identity");
    require(
        group.path("remoteProcessGroups").isEmpty()
            && !group.hasNonNull("versionedFlowCoordinates"),
        "flatten nested versions and remove remote groups before review");
    require(
        top
            || !group.hasNonNull("groupIdentifier")
            || group.path("groupIdentifier").asText().equals(parent),
        "group ancestry mismatch");
    parents.put(groupId, parent);
    String context =
        group.hasNonNull("parameterContextName") ? name(group.path("parameterContextName")) : null;
    require(context == null || declared.has(context), "unmapped group context");
    for (String kind : List.of("controllerServices", "processors")) {
      for (var item : list(group, kind)) {
        String key = id(item);
        require(ids.add(key), "duplicate versioned identity");
        require(nodes.size() < 500, "more than 500 components");
        require(
            !item.hasNonNull("groupIdentifier")
                || groupId.equals(item.path("groupIdentifier").asText()),
            "component group mismatch");
        require(item.path("type").isTextual(), "missing component type");
        if (kind.equals("controllerServices")) services.add(key);
        nodes.put(key, new Component(key, groupId, context, item.path("type").textValue(), item));
      }
    }
    for (var child : list(group, "processGroups")) visit(child, groupId, declared, false);
  }

  private boolean visible(Component consumer, Component service) {
    for (String group = consumer.group; group != null; group = parents.get(group)) {
      if (group.equals(service.group)) return true;
    }
    return false;
  }

  private Route evaluate(Component sink) {
    var problems = new TreeSet<String>();
    var fields = new TreeMap<String, Field>();
    if (!credentialsVerified.contains(sink.id)) problems.add("unverified credential requirements");
    checkProperties(sink, problems);
    if (sink.type.equals(HTTP) && sink.compatible("nifi-standard-nar")) {
      if (!"False".equals(sink.raw("Response Redirects Enabled")))
        problems.add("redirects possible");
      if (sink.raw("Request Username") != null
          || sink.raw("Request Password") != null
          || sink.raw("Request OAuth2 Access Token Provider") != null
          || sink.raw("SSL Context Service") != null
          || sink.raw("Proxy Configuration Service") != null
          || sink.raw("Request Header Attributes Pattern") != null)
        problems.add("authentication, proxy or dynamic headers");
      field(sink, sink, URL, fields, problems);
    } else if (sink.type.equals(KAFKA) && sink.compatible("nifi-kafka-nar")) {
      if (!"FROM_PROPERTIES".equals(sink.raw("Record Metadata Strategy"))
          || sink.raw("Record Reader") != null) problems.add("record-based metadata");
      field(sink, sink, TOPIC, fields, problems);
      String key = sink.raw(LINK);
      Component service = key == null ? null : nodes.get(key);
      if (service == null
          || !services.contains(key)
          || !service.type.equals(SERVICE)
          || !service.compatible("nifi-kafka-3-service-nar")
          || !visible(sink, service)
          || !sink.json
              .path("propertyDescriptors")
              .path(LINK)
              .path("identifiesControllerService")
              .asBoolean()) {
        problems.add("missing, incompatible or out-of-scope service");
      } else {
        checkProperties(service, problems);
        if (!"PLAINTEXT".equals(service.raw("security.protocol")))
          problems.add("secured Kafka connection");
        field(sink, service, BROKERS, fields, problems);
      }
    } else problems.add("unsupported processor or bundle");

    var rule = policy.path(sink.id);
    if (!rule.isObject() || rule.size() != fields.size())
      problems.add("incomplete destination policy");
    boolean match = fields.values().stream().allMatch(f -> Objects.equals(f.target, f.expected));
    String state = problems.isEmpty() ? (match ? "MATCH" : "MISMATCH") : "UNKNOWN";
    if (state.equals("MISMATCH")) {
      fields.forEach(
          (key, f) -> {
            if (!f.target.equals(f.expected)) {
              mismatches.add(new Property(f.owner, key));
              var owner = nodes.get(f.owner);
              candidates.addAll(bindings.candidates(owner.context, owner.raw(key), f.expected));
            }
          });
    }
    return new Route(sink.id, sink.group, sink.type, fields, state, problems);
  }

  private void checkProperties(Component c, Set<String> problems) {
    for (var entry : c.properties().properties()) {
      if (entry.getValue().isNull()) continue;
      String key = entry.getKey();
      var descriptor = c.json.path("propertyDescriptors").path(key);
      if (!key.equals(descriptor.path("name").textValue())
          || !descriptor.path("sensitive").isBoolean()
          || !descriptor.path("dynamic").isBoolean()
          || !descriptor.path("identifiesControllerService").isBoolean())
        problems.add("incomplete property descriptor");
      if (descriptor.path("identifiesControllerService").asBoolean()
          && !(c.type.equals(KAFKA) && key.equals(LINK)))
        problems.add("unsupported service dependency");
      if (descriptor.path("sensitive").asBoolean()) problems.add("sensitive property");
      // Allow only literal extension headers. A dynamic Host or credential can supersede routing.
      var resolved = values.get(new Property(c.id, key));
      if (descriptor.path("dynamic").asBoolean()
          && !(c.type.equals(HTTP)
              && key.matches("X-[a-zA-Z0-9-]+")
              && resolved.origins().isEmpty()
              && resolved.problem() == null)) problems.add("dynamic property");
      if (key.equalsIgnoreCase("Host")
          || key.equalsIgnoreCase("Authorization")
          || key.equalsIgnoreCase("Proxy-Authorization")) problems.add("header override");
      if (c.raw(key).contains("#{") && values.get(new Property(c.id, key)).problem() != null)
        problems.add("unresolved property");
    }
  }

  private void field(
      Component sink,
      Component owner,
      String key,
      Map<String, Field> fields,
      Set<String> problems) {
    var value = values.get(new Property(owner.id, key));
    String actual = null;
    if (owner.json.path("propertyDescriptors").path(key).path("sensitive").asBoolean())
      problems.add("sensitive destination");
    else if (value == null) problems.add("missing " + key);
    else if (value.problem() != null) problems.add(value.problem());
    else if (!valid(key, value.text())) problems.add("unsupported " + key);
    else actual = value.text();
    String expected = policy.path(sink.id).path(key).textValue();
    if (!valid(key, expected)) {
      problems.add("missing or invalid policy for " + key);
      expected = null;
    }
    fields.put(
        key,
        new Field(
            owner.id,
            owner.group,
            owner.context,
            value == null ? List.of() : value.origins(),
            actual,
            expected));
  }

  private static boolean valid(String key, String text) {
    if (text == null || text.length() > 1024) return false;
    if (key.equals(TOPIC))
      return text.matches("[A-Za-z0-9._-]{1,249}") && !text.equals(".") && !text.equals("..");
    if (key.equals(BROKERS)) {
      for (var broker : text.split(",", -1)) {
        if (!broker.matches("[A-Za-z0-9.-]+:[0-9]{1,5}")) return false;
        int port = Integer.parseInt(broker.substring(broker.indexOf(':') + 1));
        if (port < 1 || port > 65535) return false;
      }
      return true;
    }
    if (!text.matches("https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?(/[A-Za-z0-9._~-]*)*")) return false;
    var uri = URI.create(text);
    return uri.getHost() != null
        && uri.getPort() != 0
        && uri.getPort() <= 65535
        && uri.normalize().equals(uri);
  }

  boolean matches() {
    return routes.values().stream().allMatch(r -> r.status.equals("MATCH"));
  }
}
