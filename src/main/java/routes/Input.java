package routes;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

final class Input {
  private Input() {}

  static final JsonMapper JSON =
      JsonMapper.builder()
          .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .build();

  static {
    JSON.getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder()
                .maxNestingDepth(100)
                .maxStringLength(8192)
                .maxNameLength(256)
                .build());
  }

  static JsonNode load(String file) throws IOException {
    var path = Path.of(file);
    require(Files.isRegularFile(path), "expected a regular input file");
    try (var in = Files.newInputStream(path)) {
      byte[] data = in.readNBytes(2097153);
      require(data.length <= 2097152, "input exceeds 2 MiB");
      var node = JSON.readTree(data);
      require(node.isObject(), "expected a JSON object");
      return node;
    }
  }

  static void require(boolean valid, String message) {
    if (!valid) throw new IllegalArgumentException(message);
  }

  static JsonNode map(JsonNode parent, String key) {
    var value = parent.path(key);
    require(value.isObject(), "missing object " + key);
    return value;
  }

  static JsonNode list(JsonNode parent, String key) {
    var value = parent.path(key);
    require(value.isArray(), "missing array " + key);
    return value;
  }

  static String name(JsonNode node) {
    require(
        node.isTextual()
            && node.textValue().matches("[A-Za-z0-9._ -]{1,160}")
            && !node.textValue().isBlank(),
        "invalid identifier or name");
    return node.textValue();
  }

  static String id(JsonNode node) {
    return name(node.path("identifier"));
  }

  static boolean flag(JsonNode node, String key) {
    require(!node.has(key) || node.path(key).isBoolean(), "invalid flag " + key);
    return node.path(key).asBoolean(false);
  }
}
