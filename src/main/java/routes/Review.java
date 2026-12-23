package routes;

import static routes.Bindings.*;
import static routes.Graph.*;
import static routes.Input.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

final class Review {
  record Trial(
      Edit edit,
      Integer exposedContexts,
      Set<String> changedSinks,
      List<Property> collateral,
      Set<String> remaining,
      boolean safe,
      String invalidReason) {}

  record Report(
      String revision,
      String decision,
      Collection<Route> routes,
      List<Trial> trials,
      Edit proposal) {}

  private Review() {}

  static Report inspect(JsonNode flow, JsonNode inventory, JsonNode policy, JsonNode fresh) {
    var revision = name(inventory.path("revision"));
    if (fresh != null && !fresh.equals(inventory))
      return new Report(revision, "STALE", List.of(), List.of(), null);

    var baseline = new Graph(flow, inventory, policy, null);
    var trials = new ArrayList<Trial>();
    for (var edit : baseline.candidates) {
      // Rebuild every parameter lookup and every service edge for each proposed edit.
      Graph after;
      try {
        after = new Graph(flow, inventory, policy, edit);
      } catch (IllegalArgumentException ex) {
        // A newly shadowed, incompatible binding invalidates this edit alone.
        trials.add(new Trial(edit, null, Set.of(), List.of(), Set.of(), false, ex.getMessage()));
        continue;
      }
      var collateral = new ArrayList<Property>();
      baseline.values.forEach(
          (key, old) -> {
            var revised = after.values.get(key);
            if (!old.equals(revised) && !baseline.mismatches.contains(key)) collateral.add(key);
          });
      var changed = new TreeSet<String>();
      var remaining = new TreeSet<String>();
      after.routes.forEach(
          (id, route) -> {
            if (!baseline.routes.get(id).equals(route)) changed.add(id);
            if (!route.status().equals("MATCH")) remaining.add(id);
          });
      boolean safe = after.matches() && collateral.isEmpty() && !changed.isEmpty();
      trials.add(
          new Trial(
              edit, after.bindings.exposure(edit), changed, collateral, remaining, safe, null));
    }
    var best =
        trials.stream().filter(Trial::safe).min(Comparator.comparingInt(Trial::exposedContexts));
    String state =
        baseline.matches()
            ? "MATCH"
            : best.isPresent() ? (fresh == null ? "PROPOSED" : "RECHECKED") : "BLOCKED";
    return new Report(
        revision, state, baseline.routes.values(), trials, best.map(Trial::edit).orElse(null));
  }
}
