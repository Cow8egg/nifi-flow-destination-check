package routes;

import static org.junit.jupiter.api.Assertions.*;
import static routes.Graph.*;
import static routes.Input.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReviewTest {
  private final ObjectNode flow = (ObjectNode) load("examples/flow.json");
  private final ObjectNode inventory = (ObjectNode) load("examples/inventory.json");
  private final ObjectNode policy = (ObjectNode) load("examples/policy.json");
  private final ObjectNode root = (ObjectNode) flow.get("flowContents");
  private final ObjectNode billing = (ObjectNode) root.at("/processGroups/0");
  private final ObjectNode archive = (ObjectNode) root.at("/processGroups/1");
  private final ObjectNode send = (ObjectNode) billing.at("/processors/2");
  private final ObjectNode publish = (ObjectNode) billing.at("/processors/0");
  private final ObjectNode service = (ObjectNode) root.at("/controllerServices/0");

  ReviewTest() throws IOException {}

  private Review.Report report() {
    return Review.inspect(flow, inventory, policy, null);
  }

  private Route route(JsonNode sink) {
    return report().routes().stream()
        .filter(r -> r.component().equals(id(sink)))
        .findFirst()
        .orElseThrow();
  }

  private void parameter(String context, String key, String value) {
    ObjectNode c = (ObjectNode) flow.at("/parameterContexts/" + context);
    c.withArray("parameters")
        .addObject()
        .put("name", key)
        .put("value", value)
        .put("sensitive", false);
  }

  @Test
  void sharedEditFailsEvenWhenItFixesTheIntendedSink() {
    var result = report();
    assertEquals("PROPOSED", result.decision());
    assertEquals(new Bindings.Edit("Billing", "endpoint", "http://green:8000"), result.proposal());
    var shared =
        result.trials().stream()
            .filter(t -> t.edit().context().equals("Shared"))
            .findFirst()
            .orElseThrow();
    assertFalse(shared.safe());
    assertEquals(2, shared.changedSinks().size());
    assertEquals(Set.of(id(archive.at("/processors/0"))), shared.remaining());
    assertEquals("http://blue:8000/billing", route(send).fields().get(URL).target());
    parameter("Billing", "endpoint", "http://green:8000");
    assertEquals("MATCH", report().decision());
  }

  @Test
  void nonRoutingPropertyCannotChange() {
    ((ObjectNode) billing.at("/processors/1/properties")).put("Custom Text", "#{endpoint}");
    assertNull(report().proposal());
    assertTrue(
        report().trials().stream()
            .allMatch(t -> t.collateral().stream().anyMatch(p -> p.key().equals("Custom Text"))));
  }

  @Test
  void existingGroupSharingAContextHasAVeto() {
    var other = archive.deepCopy();
    other.put("identifier", "resident").put("parameterContextName", "Billing");
    var sink = (ObjectNode) other.at("/processors/0");
    sink.put("groupIdentifier", "resident").put("identifier", "resident-sink");
    for (String name : List.of("Billing", "Fallback")) {
      ((ObjectNode) inventory.get("contexts"))
          .set(name, flow.get("parameterContexts").get(name).deepCopy());
    }
    inventory.withArray("flows").add(other);
    inventory.withArray("credentialFree").add("resident-sink");
    policy.set("resident-sink", policy.get(id(archive.at("/processors/0"))).deepCopy());
    assertEquals("BLOCKED", report().decision());
    assertTrue(report().trials().stream().allMatch(t -> t.remaining().contains("resident-sink")));
  }

  @Test
  void serviceUsesItsOwnGroupAndCannotBeReachedAcrossSiblings() {
    assertEquals("broker:9092", route(publish).fields().get(BROKERS).target());
    root.withArray("controllerServices").removeAll();
    service.put("groupIdentifier", id(archive));
    parameter("Archive", "broker", "broker:9092");
    archive.withArray("controllerServices").add(service);
    assertEquals("UNKNOWN", route(publish).status());
    assertNull(report().proposal());
  }

  @Test
  void brokerOverrideRechecksEveryConsumer() {
    parameter("Billing", "endpoint", "http://green:8000");
    ((ObjectNode) policy.get(id(publish))).put(BROKERS, "new:9092");
    assertEquals("Transport", report().proposal().context());
    var other = publish.deepCopy();
    other.put("identifier", "other").put("groupIdentifier", id(archive));
    ((ObjectNode) other.get("properties")).put(TOPIC, "invoices");
    archive.withArray("processors").add(other);
    inventory.withArray("credentialFree").add("other");
    policy.putObject("other").put(BROKERS, "broker:9092").put(TOPIC, "invoices");
    assertNull(report().proposal());
    assertTrue(report().trials().getFirst().remaining().contains("other"));
  }

  @Test
  void serviceReferenceCannotBeGuessed() {
    ((ObjectNode) publish.get("properties")).put(LINK, "#{link}");
    parameter("Billing", "link", id(service));
    assertEquals("UNKNOWN", route(publish).status());
  }

  @Test
  void groupsDoNotAutomaticallyInheritAParentGroupContext() {
    billing.remove("parameterContextName");
    root.put("parameterContextName", "Billing");
    assertEquals("UNKNOWN", route(send).status());
    assertNull(report().proposal());
  }

  @Test
  void inheritedAliasConsultsConsumerOverridesOnlyOnce() {
    parameter("Shared", "alias", "#{endpoint}");
    ((ObjectNode) inventory.at("/contexts/Shared"))
        .withArray("parameters")
        .addObject()
        .put("name", "alias")
        .put("value", "#{endpoint}")
        .put("sensitive", false);
    parameter("Billing", "endpoint", "http://green:8000");
    ((ObjectNode) send.get("properties")).put(URL, "#{alias}/billing");
    var target = route(send).fields().get(URL);
    assertEquals("http://green:8000/billing", target.target());
    assertEquals("Billing", target.origins().getLast().source());
    parameter("Billing", "chain", "#{alias}");
    ((ObjectNode) send.get("properties")).put(URL, "#{chain}/billing");
    assertEquals("UNKNOWN", route(send).status());
  }

  @Test
  void quotedAndEscapedReferencesFollowNiFiTokens() {
    var bindings = new Bindings(flow, inventory, null);
    assertEquals("#{endpoint}", bindings.resolve("Billing", "##{endpoint}").text());
    assertEquals("#http://blue:8000", bindings.resolve("Billing", "###{'endpoint'}").text());
    assertEquals(0, bindings.resolve("Billing", "##{endpoint}").origins().size());
  }

  @Test
  void unknownAndSensitiveTargetsAreNeverApprovedOrEchoed() {
    var p = (ObjectNode) send.get("properties");
    for (String raw :
        List.of(
            "${{route}",
            "http://host/?token=hidden",
            "http://hidden@host",
            "#{absent}",
            "##{endpoint}")) {
      p.put(URL, raw);
      assertEquals("UNKNOWN", route(send).status());
      assertNull(route(send).fields().get(URL).target());
      assertNull(report().proposal());
    }
    p.put(URL, "#{managed}");
    parameter("Billing", "managed", "http://hidden");
    ((ObjectNode) flow.at("/parameterContexts/Billing/parameters/2")).put("provided", true);
    assertEquals("UNKNOWN", route(send).status());
    assertFalse(report().toString().contains("hidden"));
  }

  @Test
  void missingCredentialAttestationAndUnknownDescriptorsBlockEveryRepair() {
    inventory.withArray("credentialFree").remove(1);
    assertEquals("UNKNOWN", route(publish).status());
    assertNull(report().proposal());
    ((ObjectNode) send.get("properties")).put("Opaque", "value");
    assertEquals("UNKNOWN", route(send).status());
  }

  @Test
  void revisedOrModifiedTargetIsStale() {
    assertEquals(
        "RECHECKED", Review.inspect(flow, inventory, policy, inventory.deepCopy()).decision());
    for (var fresh :
        List.of(
            inventory.deepCopy().put("revision", "stage-15"),
            inventory.deepCopy().put("mode", "independent"))) {
      var result = Review.inspect(flow, inventory, policy, fresh);
      assertEquals("STALE", result.decision());
      assertNull(result.proposal());
    }
  }

  @Test
  void incompleteGraphsAndCollisionsFailClosed() {
    inventory.put("complete", false);
    assertThrows(IllegalArgumentException.class, this::report);
    inventory.put("complete", true).put("mode", "independent");
    assertThrows(IllegalArgumentException.class, this::report);
    inventory.put("mode", "reuse");
    service.put("identifier", id(send));
    assertThrows(IllegalArgumentException.class, this::report);
  }

  @Test
  void cyclesAndMissingParentsAreRejected() {
    var parents =
        ((ObjectNode) flow.at("/parameterContexts/Billing"))
            .withArray("inheritedParameterContexts");
    parents.add("Missing");
    assertThrows(IllegalArgumentException.class, this::report);
    parents.removeAll().add("Billing");
    assertThrows(IllegalArgumentException.class, this::report);
  }

  @Test
  void invalidInputCannotBeSilentlyTruncated(@TempDir Path temp) throws IOException {
    var file = temp.resolve("spaces are fine.json");
    for (String raw : List.of("{\"key\":1,\"key\":2}", "{} {}", " ".repeat(2097153))) {
      Files.writeString(file, raw);
      assertEquals(2, Main.run(new String[] {file.toString(), "inv", "policy"}));
    }
  }

  @Test
  void descendantAliasConsumesAnEditedAncestorEvenWithoutDirectReferences() {
    var guest = archive.deepCopy();
    guest.put("identifier", "guest").put("parameterContextName", "Guest");
    ((ObjectNode) guest.at("/processors/0"))
        .put("identifier", "guest-http")
        .put("groupIdentifier", "guest");
    ((ObjectNode) guest.at("/processors/0/properties")).put(URL, "#{other}/archive");
    root.withArray("processGroups").add(guest);
    inventory.withArray("credentialFree").add("guest-http");
    policy.set("guest-http", policy.get(id(archive.at("/processors/0"))).deepCopy());
    var ctx = ((ObjectNode) flow.get("parameterContexts")).putObject("Guest").put("name", "Guest");
    ctx.putArray("inheritedParameterContexts").add("Billing");
    parameter("Guest", "other", "#{endpoint}");
    assertNull(report().proposal());
    assertTrue(report().trials().stream().allMatch(t -> t.changedSinks().contains("guest-http")));
    parameter("Guest", "endpoint", "http://blue:8000");
    assertEquals("Billing", report().proposal().context());
    assertTrue(report().trials().stream().noneMatch(t -> t.changedSinks().contains("guest-http")));
  }

  @Test
  void unsupportedDependenciesCannotDisappearFromReview() {
    inventory.putArray("reportingTasks").addObject();
    assertThrows(IllegalArgumentException.class, this::report);
    inventory.remove("reportingTasks");
    service.put("type", "other.service.Connection");
    assertThrows(IllegalArgumentException.class, this::report);
  }

  @Test
  void invalidSensitivityAndHiddenValuesFailClosed() {
    parameter("Billing", "endpoint", "http://hidden");
    ((ObjectNode) flow.at("/parameterContexts/Billing/parameters/2")).put("sensitive", true);
    assertThrows(IllegalArgumentException.class, this::report);
    ((ObjectNode) flow.at("/parameterContexts/Billing/parameters/2")).put("sensitive", false);
    ((ObjectNode) send.at("/propertyDescriptors/HTTP URL")).put("sensitive", true);
    assertEquals("UNKNOWN", route(send).status());
    assertFalse(report().toString().contains("hidden"));
  }

  @Test
  void missingPolicyDoesNotGrantApproval() {
    policy.remove(id(publish));
    assertEquals("UNKNOWN", route(publish).status());
    assertNull(report().proposal());
  }

  @Test
  void earlierParentTakesPriorityAndNullDoesNotFallThrough() {
    var parents =
        ((ObjectNode) flow.at("/parameterContexts/Billing"))
            .withArray("inheritedParameterContexts");
    parents.removeAll().add("Fallback").add("Shared");
    assertEquals("http://none:8000/billing", route(send).fields().get(URL).target());
    ((ObjectNode) flow.at("/parameterContexts/Fallback/parameters/0")).putNull("value");
    assertEquals("UNKNOWN", route(send).status());
  }

  @Test
  void externalServiceMustBeAnExplicitAncestor() {
    root.withArray("controllerServices").removeAll();
    var parent =
        inventory
            .withArray("flows")
            .addObject()
            .put("identifier", "parent")
            .put("parameterContextName", "Transport");
    parent.putArray("processors");
    parent.putArray("processGroups");
    parent.putArray("controllerServices").add(service.put("groupIdentifier", "parent"));
    ((ObjectNode) inventory.get("contexts"))
        .set("Transport", flow.at("/parameterContexts/Transport").deepCopy());
    assertEquals("UNKNOWN", route(publish).status());
    inventory.put("parentGroup", "parent");
    assertEquals("MATCH", route(publish).status());
  }

  @Test
  void invalidTrialCannotHideASafeAlternative() {
    var contexts = (ObjectNode) flow.get("parameterContexts");
    var extra = contexts.putObject("Extra").put("name", "Extra");
    extra.putArray("inheritedParameterContexts");
    extra.putArray("parameters");
    ((ObjectNode) contexts.get("Billing"))
        .withArray("inheritedParameterContexts")
        .insert(0, "Extra");
    var dependent = contexts.putObject("Dependent").put("name", "Dependent");
    dependent.putArray("inheritedParameterContexts").add("Extra");
    dependent.putArray("parameters").addObject().put("name", "endpoint").put("sensitive", true);
    var result = report();
    assertEquals("Billing", result.proposal().context());
    var rejected =
        result.trials().stream()
            .filter(t -> t.edit().context().equals("Extra"))
            .findFirst()
            .orElseThrow();
    assertFalse(rejected.safe());
    assertEquals("conflicting inherited sensitivity", rejected.invalidReason());
  }
}
