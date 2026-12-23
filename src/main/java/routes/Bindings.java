package routes;

import static routes.Input.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.apache.nifi.parameter.ExpressionLanguageAgnosticParameterParser;
import org.apache.nifi.parameter.ParameterReference;
import org.apache.nifi.parameter.ParameterReferenceUtils;

/** Resolves only static parameter tokens. Expression Language is never evaluated. */
final class Bindings {
  record Edit(String context, String parameter, String value) {}

  record Origin(String name, String source, String disposition) {}

  record Value(String text, List<Origin> origins, String problem) {}

  record Parameter(String value, boolean protectedValue, boolean sensitive) {}

  record Context(
      List<String> parents,
      Map<String, Parameter> parameters,
      boolean provided,
      String disposition) {}

  private final Map<String, Context> contexts = new TreeMap<>();
  private final Map<String, List<String>> precedence = new HashMap<>();
  private final ExpressionLanguageAgnosticParameterParser parser =
      new ExpressionLanguageAgnosticParameterParser();

  Bindings(JsonNode flow, JsonNode inventory, Edit edit) {
    var mode = name(inventory.path("mode"));
    require(Set.of("reuse", "independent").contains(mode), "choose reuse or independent");
    map(inventory, "contexts").properties().forEach(e -> add(e.getKey(), e.getValue(), "resident"));
    validateGraph();
    map(flow, "parameterContexts")
        .properties()
        .forEach(
            e -> {
              var key = e.getKey();
              var current = contexts.get(key);
              if (current == null) add(key, e.getValue(), "create");
              else {
                require(mode.equals("reuse"), "independent names must be distinct before import");
                var incoming = parse(key, e.getValue(), "create");
                require(
                    current.parents.equals(incoming.parents),
                    "parent lists differ, supply a reconciled snapshot");
                incoming.parameters.forEach(
                    (p, v) -> {
                      var retained = current.parameters.get(p);
                      require(
                          retained != null && v.sensitive == retained.sensitive,
                          "reused context differs in membership or sensitivity");
                    });
                contexts.put(
                    key,
                    new Context(current.parents, current.parameters, current.provided, "retain"));
              }
            });
    if (edit != null) {
      var owner = contexts.get(edit.context);
      require(!owner.provided, "cannot edit managed context");
      owner.parameters.put(edit.parameter, new Parameter(edit.value, false, false));
    }
    validateGraph();
  }

  private void add(String key, JsonNode node, String disposition) {
    require(contexts.size() < 128, "more than 128 contexts");
    contexts.put(key, parse(key, node, disposition));
  }

  private static Context parse(String key, JsonNode node, String disposition) {
    require(key.equals(name(node.path("name"))), "context key must equal its name");
    var parents = new ArrayList<String>();
    for (var parent : list(node, "inheritedParameterContexts")) {
      var p = name(parent);
      require(!parents.contains(p), "duplicate inherited context");
      parents.add(p);
    }
    boolean managed =
        node.hasNonNull("parameterProvider")
            || node.hasNonNull("parameterProviderName")
            || node.hasNonNull("parameterProviderConfiguration");
    var parameters = new HashMap<String, Parameter>();
    for (var p : list(node, "parameters")) {
      var param = name(p.path("name"));
      boolean supplied = flag(p, "provided");
      managed |= supplied;
      boolean hidden =
          flag(p, "sensitive")
              || supplied
              || p.hasNonNull("assetIds") && !p.path("assetIds").isEmpty();
      require(p.path("sensitive").isBoolean(), "provide sensitivity for every parameter");
      require(!p.hasNonNull("value") || p.path("value").isTextual(), "invalid parameter value");
      require(
          parameters.put(
                  param,
                  new Parameter(
                      hidden ? null : p.path("value").textValue(), hidden, flag(p, "sensitive")))
              == null,
          "duplicate parameter");
    }
    if (managed) parameters.replaceAll((param, p) -> new Parameter(null, true, p.sensitive));
    return new Context(parents, parameters, managed, disposition);
  }

  private void validateGraph() {
    precedence.clear();
    for (var key : contexts.keySet()) {
      var sensitivity = new HashMap<String, Boolean>();
      for (String source : order(key, new HashSet<>())) {
        contexts
            .get(source)
            .parameters
            .forEach(
                (name, value) -> {
                  Boolean previous = sensitivity.putIfAbsent(name, value.sensitive);
                  require(
                      previous == null || previous == value.sensitive,
                      "conflicting inherited sensitivity");
                });
      }
    }
  }

  private List<String> order(String key, Set<String> path) {
    require(path.size() < 32 && path.add(key), "cyclic or deep context graph");
    var current = contexts.get(key);
    require(current != null, "missing inherited context");
    if (!precedence.containsKey(key)) {
      var order = new LinkedHashSet<String>();
      order.add(key);
      for (var parent : current.parents) order.addAll(order(parent, path));
      precedence.put(key, List.copyOf(order));
    }
    path.remove(key);
    return precedence.get(key);
  }

  private Parameter find(String context, String key, List<Origin> trace) {
    if (context == null) return null;
    require(contexts.containsKey(context), "group context absent from inventory");
    for (String source : precedence.get(context)) {
      var owner = contexts.get(source);
      if (owner.parameters.containsKey(key)) {
        trace.add(new Origin(key, source, owner.disposition));
        return owner.parameters.get(key);
      }
    }
    return null;
  }

  Value resolve(String context, String raw) {
    var trace = new ArrayList<Origin>();
    var tokens = parser.parseTokens(raw);
    var out = new StringBuilder();
    int start = 0;
    String problem = null;
    for (var token : tokens) {
      out.append(raw, start, token.getStartOffset());
      start = token.getEndOffset() + 1;
      if (token instanceof ParameterReference ref) {
        var parameter = find(context, ref.getParameterName(), trace);
        if (parameter != null && parameter.value != null) {
          // NiFi 2.13 resolves a whole-value alias against the original merged map only once.
          String target =
              ParameterReferenceUtils.extractOneToOneParameterReference(parameter.value);
          if (target != null) {
            // Direct lookup can bypass merged resolution in a context without parents.
            if (contexts.get(context).parents.isEmpty()) problem = "unverified local alias";
            parameter = find(context, target, trace);
          }
        }
        if (parameter == null || parameter.value == null)
          problem = "missing, sensitive or provided parameter";
        else out.append(parameter.value);
      } else out.append(token.getValue(null));
      require(out.length() <= 8192 && trace.size() <= 32, "expanded property too large");
    }
    out.append(raw, start, raw.length());
    if (out.indexOf("${") >= 0 || raw.contains("${")) problem = "runtime expression";
    return new Value(out.toString(), trace, problem);
  }

  List<Edit> candidates(String context, String raw, String expected) {
    if (context == null) return List.of();
    var tokens = parser.parseTokens(raw);
    if (tokens.toList().size() != 1 || tokens.toReferenceList().size() != 1) return List.of();
    var token = tokens.toReferenceList().getFirst();
    String key = token.getParameterName();
    String before = raw.substring(0, token.getStartOffset());
    String after = raw.substring(token.getEndOffset() + 1);
    if (!expected.startsWith(before)
        || !expected.endsWith(after)
        || expected.length() <= before.length() + after.length()) return List.of();
    String replacement = expected.substring(before.length(), expected.length() - after.length());
    if (replacement.contains("#{") || replacement.contains("${")) return List.of();
    var result = new ArrayList<Edit>();
    for (String source : precedence.get(context)) {
      var owner = contexts.get(source);
      var parameter = owner.parameters.get(key);
      if (!owner.provided && (parameter == null || !parameter.protectedValue)) {
        result.add(new Edit(source, key, replacement));
      }
      if (parameter != null) break;
    }
    return result;
  }

  int exposure(Edit edit) {
    int count = 0;
    for (String key : contexts.keySet()) {
      var trace = new ArrayList<Origin>();
      find(key, edit.parameter, trace);
      if (!trace.isEmpty() && trace.getFirst().source.equals(edit.context)) count++;
    }
    return count;
  }
}
