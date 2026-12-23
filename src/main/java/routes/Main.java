package routes;

import static routes.Input.*;

import java.io.IOException;

/** Read-only promotion review for local sanitized NiFi snapshots. */
public final class Main {
  private Main() {}

  /**
   * Prints a JSON review. No target is contacted, modified or locked.
   *
   * @param args flow, destination inventory, policy and optional freshly captured inventory
   */
  public static void main(String[] args) {
    System.exit(run(args));
  }

  static int run(String[] args) {
    if (args.length == 1 && args[0].equals("--help")) {
      System.out.println(
          """
      Usage: ./check FLOW INVENTORY POLICY [FRESH_INVENTORY]
      Read sanitized local JSON. Recheck by supplying a new destination capture.
      Example: ./check examples/flow.json examples/inventory.json examples/policy.json
      Exit 0 all routes match, 1 blocked or edit required, 2 invalid input, 3 stale.
      No secrets, network requests or promotion actions.
      """);
      return 0;
    }
    try {
      require(args.length == 3 || args.length == 4, "see --help for input order");
      var result =
          Review.inspect(
              load(args[0]), load(args[1]), load(args[2]), args.length == 4 ? load(args[3]) : null);
      System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
      return switch (result.decision()) {
        case "MATCH" -> 0;
        case "STALE" -> 3;
        default -> 1;
      };
    } catch (IllegalArgumentException ex) {
      System.err.println("Invalid snapshot. " + ex.getMessage());
    } catch (IOException ex) {
      System.err.println("Cannot read input. Check paths, JSON, duplicate keys and size limits.");
    }
    return 2;
  }
}
