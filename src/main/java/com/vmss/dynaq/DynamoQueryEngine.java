package com.vmss.dynaq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.util.*;
import java.util.Base64;
import java.util.stream.Collectors;

public class DynamoQueryEngine {

    private final ObjectMapper mapper = new ObjectMapper();
    private final DynamoDbClient ddb;

    public DynamoQueryEngine() {
        this.ddb = DynamoDbClient.builder()
                .credentialsProvider(DefaultCredentialsProvider.create())
                .build();
    }

    public DynamoQueryResult execute(String specJson) {
        try {
            JsonNode spec = mapper.readTree(specJson);
            String mode = text(spec, "mode", "query"); // query | scan
            String table = requiredText(spec, "table");
            String index = text(spec, "index", null);
            boolean consistentRead = bool(spec, "consistentRead", false);
            Integer limit = integer(spec, "limit", null);
            Boolean scanIndexForward = boolAllowNull(spec, "scanIndexForward");
            String pageToken = text(spec, "pageToken", null);
            List<String> projection = readStringArray(spec.get("projection"));

            ExpressionParts expr = buildExpressions(spec);
            Map<String, AttributeValue> eks = decodePageToken(pageToken);

            if ("scan".equalsIgnoreCase(mode)) {
                ScanRequest.Builder sb = ScanRequest.builder()
                        .tableName(table)
                        .consistentRead(consistentRead)
                        .exclusiveStartKey(eks);
                if (index != null) sb = sb.indexName(index);
                if (expr.filterExpression != null) {
                    sb = sb.filterExpression(expr.filterExpression)
                           .expressionAttributeNames(expr.names)
                           .expressionAttributeValues(expr.values);
                }
                if (projection != null && !projection.isEmpty()) {
                    sb = sb.projectionExpression(buildProjection(projection))
                           .expressionAttributeNames(mergeNames(expr.names, projection));
                }
                if (limit != null) sb = sb.limit(limit);
                ScanResponse resp = ddb.scan(sb.build());
                return DynamoQueryResult.fromScan(resp);
            } else {
                QueryRequest.Builder qb = QueryRequest.builder()
                        .tableName(table)
                        .consistentRead(consistentRead)
                        .exclusiveStartKey(eks);
                if (index != null) qb = qb.indexName(index);
                if (expr.keyConditionExpression == null) {
                    throw new IllegalArgumentException("Query mode requires a key condition. Provide key.partition (and optional key.sort) or set mode=scan.");
                }
                qb = qb.keyConditionExpression(expr.keyConditionExpression);
                if (expr.filterExpression != null) qb = qb.filterExpression(expr.filterExpression);

                Map<String, String> allNames = new HashMap<>(expr.names);
                Map<String, AttributeValue> allValues = new HashMap<>(expr.values);

                if (projection != null && !projection.isEmpty()) {
                    qb = qb.projectionExpression(buildProjection(projection));
                    allNames = mergeNames(allNames, projection);
                }
                if (!allNames.isEmpty()) qb = qb.expressionAttributeNames(allNames);
                if (!allValues.isEmpty()) qb = qb.expressionAttributeValues(allValues);
                if (limit != null) qb = qb.limit(limit);
                if (scanIndexForward != null) qb = qb.scanIndexForward(scanIndexForward);

                QueryResponse resp = ddb.query(qb.build());
                return DynamoQueryResult.fromQuery(resp);
            }
        } catch (Exception e) {
            return DynamoQueryResult.error(e.getMessage());
        }
    }

    /* ===== Expression Builders ===== */

    private ExpressionParts buildExpressions(JsonNode spec) {
        Map<String, String> names = new HashMap<>();
        Map<String, AttributeValue> values = new HashMap<>();
        String keyExpr = null;
        String filterExpr = null;

        JsonNode key = spec.get("key");
        if (key != null && !key.isNull()) {
            // Partition
            JsonNode p = key.get("partition");
            if (p != null && !p.isNull()) {
                String pName = requiredText(p, "name");
                String pOp = text(p, "op", "=");
                String pAlias = nameAlias(names, pName);
                String pValAlias = valueAlias(values, pName, p.get("value"));
                keyExpr = switch (pOp) {
                    case "=" -> pAlias + " = " + pValAlias;
                    case "begins_with" -> "begins_with(" + pAlias + ", " + pValAlias + ")";
                    default -> throw new IllegalArgumentException("Unsupported partition op: " + pOp);
                };
            }
            // Sort
            JsonNode s = key.get("sort");
            if (s != null && !s.isNull()) {
                String sName = requiredText(s, "name");
                String sOp = text(s, "op", "=");
                String sAlias = nameAlias(names, sName);
                String sortExpr = switch (sOp) {
                    case "=" -> sAlias + " = " + valueAlias(values, sName, s.get("value"));
                    case ">" -> sAlias + " > " + valueAlias(values, sName, s.get("value"));
                    case ">=" -> sAlias + " >= " + valueAlias(values, sName, s.get("value"));
                    case "<" -> sAlias + " < " + valueAlias(values, sName, s.get("value"));
                    case "<=" -> sAlias + " <= " + valueAlias(values, sName, s.get("value"));
                    case "begins_with" -> "begins_with(" + sAlias + ", " + valueAlias(values, sName, s.get("value")) + ")";
                    case "between" -> sAlias + " BETWEEN " + valueAlias(values, sName + "_from", s.get("from"))
                            + " AND " + valueAlias(values, sName + "_to", s.get("to"));
                    default -> throw new IllegalArgumentException("Unsupported sort op: " + sOp);
                };
                keyExpr = keyExpr == null ? sortExpr : keyExpr + " AND " + sortExpr;
            }
        }

        // Filters (AND-composed)
        JsonNode filter = spec.get("filter");
        if (filter != null && filter.isArray() && filter.size() > 0) {
            List<String> parts = new ArrayList<>();
            for (JsonNode f : filter) {
                String path = requiredText(f, "path");
                String op = text(f, "op", "=");
                String a = nameAlias(names, path);
                String clause = switch (op) {
                    case "=" -> a + " = " + valueAlias(values, path, f.get("value"));
                    case "!=" -> a + " <> " + valueAlias(values, path, f.get("value"));
                    case ">" -> a + " > " + valueAlias(values, path, f.get("value"));
                    case ">=" -> a + " >= " + valueAlias(values, path, f.get("value"));
                    case "<" -> a + " < " + valueAlias(values, path, f.get("value"));
                    case "<=" -> a + " <= " + valueAlias(values, path, f.get("value"));
                    case "begins_with" -> "begins_with(" + a + ", " + valueAlias(values, path, f.get("value")) + ")";
                    case "contains" -> "contains(" + a + ", " + valueAlias(values, path, f.get("value")) + ")";
                    case "attribute_exists" -> "attribute_exists(" + a + ")";
                    case "attribute_not_exists" -> "attribute_not_exists(" + a + ")";
                    default -> throw new IllegalArgumentException("Unsupported filter op: " + op);
                };
                parts.add(clause);
            }
            filterExpr = String.join(" AND ", parts);
        }

        return new ExpressionParts(keyExpr, filterExpr, names, values);
    }

    private static Map<String, String> mergeNames(Map<String, String> names, List<String> projection) {
        Map<String, String> out = new HashMap<>(names);
        for (String p : projection) out.putIfAbsent("#" + p.replace(".", "_"), p);
        return out;
    }

    private static String buildProjection(List<String> projection) {
        return projection.stream().map(p -> "#" + p.replace(".", "_"))
                .collect(Collectors.joining(", "));
    }

    /* ===== JSON helpers ===== */
    private static String requiredText(JsonNode node, String field) {
        if (node == null || node.get(field) == null || node.get(field).isNull())
            throw new IllegalArgumentException("Missing required field: " + field);
        return node.get(field).asText();
    }
    private static String text(JsonNode node, String field, String def) {
        if (node == null || node.get(field) == null || node.get(field).isNull()) return def;
        return node.get(field).asText();
    }
    private static Integer integer(JsonNode node, String field, Integer def) {
        if (node == null || node.get(field) == null || node.get(field).isNull()) return def;
        return node.get(field).asInt();
    }
    private static Boolean bool(JsonNode node, String field, boolean def) {
        if (node == null || node.get(field) == null || node.get(field).isNull()) return def;
        return node.get(field).asBoolean();
    }
    private static Boolean boolAllowNull(JsonNode node, String field) {
        if (node == null || node.get(field) == null || node.get(field).isNull()) return null;
        return node.get(field).asBoolean();
    }

    /* ===== Expression helpers ===== */
    private static String nameAlias(Map<String, String> names, String actual) {
        String alias = "#" + actual.replace(".", "_");
        names.put(alias, actual);
        return alias;
    }
    private static String valueAlias(Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> values, String base, JsonNode node) {
        String key = ":" + base.replace(".", "_");
        values.put(key, toAttr(node));
        return key;
    }
    private static software.amazon.awssdk.services.dynamodb.model.AttributeValue toAttr(JsonNode node) {
        if (node == null || node.isNull()) return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().nul(true).build();
        if (node.isNumber()) return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().n(node.asText()).build();
        if (node.isBoolean()) return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().bool(node.asBoolean()).build();
        if (node.isArray()) {
            java.util.List<software.amazon.awssdk.services.dynamodb.model.AttributeValue> list = new java.util.ArrayList<>();
            node.forEach(n -> list.add(toAttr(n)));
            return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().l(list).build();
        }
        return software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().s(node.asText()).build();
    }

    /* ===== Pagination encoding/decoding ===== */
    private static Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> decodePageToken(String token) {
        if (token == null || token.isBlank()) return java.util.Collections.emptyMap();
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(token);
            String json = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            java.util.Map<String, java.util.Map<String, String>> raw =
                new com.fasterxml.jackson.databind.ObjectMapper().readValue(json, java.util.Map.class);
            java.util.Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> out = new java.util.HashMap<>();
            for (var e : raw.entrySet()) {
                var v = e.getValue();
                if (v.containsKey("S")) out.put(e.getKey(), software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().s(v.get("S")).build());
                else if (v.containsKey("N")) out.put(e.getKey(), software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().n(v.get("N")).build());
                else if (v.containsKey("B")) out.put(e.getKey(), software.amazon.awssdk.services.dynamodb.model.AttributeValue.builder().b(SdkBytes.fromByteArray(Base64.getDecoder().decode(v.get("B")))).build());
            }
            return out;
        } catch (Exception e) {
            return java.util.Collections.emptyMap();
        }
    }

    private record ExpressionParts(String keyConditionExpression,
                                   String filterExpression,
                                   Map<String, String> names,
                                   Map<String, software.amazon.awssdk.services.dynamodb.model.AttributeValue> values) { }
}
