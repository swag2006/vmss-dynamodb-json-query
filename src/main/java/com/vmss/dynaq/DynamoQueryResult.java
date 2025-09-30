package com.vmss.dynaq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

public class DynamoQueryResult {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, Object> payload = new HashMap<>();

    private DynamoQueryResult() {}

    public static DynamoQueryResult fromQuery(QueryResponse resp) {
        DynamoQueryResult r = new DynamoQueryResult();
        r.payload.put("count", resp.count());
        r.payload.put("scannedCount", resp.scannedCount());
        r.payload.put("items", resp.items());
        r.payload.put("pageToken", encodeLEK(resp.lastEvaluatedKey()));
        return r;
    }

    public static DynamoQueryResult fromScan(ScanResponse resp) {
        DynamoQueryResult r = new DynamoQueryResult();
        r.payload.put("count", resp.count());
        r.payload.put("scannedCount", resp.scannedCount());
        r.payload.put("items", resp.items());
        r.payload.put("pageToken", encodeLEK(resp.lastEvaluatedKey()));
        return r;
    }

    public static DynamoQueryResult error(String message) {
        DynamoQueryResult r = new DynamoQueryResult();
        r.payload.put("error", message);
        return r;
    }

    public String json() {
        try {
            return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            return "{"error":"" + e.getMessage() + ""}";
        }
    }

    private static String encodeLEK(Map<String, AttributeValue> lek) {
        if (lek == null || lek.isEmpty()) return null;
        Map<String, Map<String, String>> raw = new HashMap<>();
        for (var e : lek.entrySet()) {
            Map<String, String> v = new HashMap<>();
            if (e.getValue().s() != null) v.put("S", e.getValue().s());
            else if (e.getValue().n() != null) v.put("N", e.getValue().n());
            else if (e.getValue().b() != null) v.put("B", Base64.getEncoder().encodeToString(e.getValue().b().asByteArray()));
            raw.put(e.getKey(), v);
        }
        try {
            String json = new ObjectMapper().writeValueAsString(raw);
            return Base64.getUrlEncoder().encodeToString(json.getBytes());
        } catch (Exception ex) {
            return null;
        }
    }
}
