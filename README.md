# VMSS DynamoDB JSON Query Framework

A lightweight Java (AWS SDK v2) framework that converts a **JSON query spec** into a DynamoDB `QueryRequest` or `ScanRequest`.
It supports **any table and any number of indexes** (GSI/LSI) by specifying the index name in the JSON. Reuse the same engine across tables just by changing JSON.

## Features
- Works with **any table/index** (no POJOs required)
- Key condition ops: `=`, `begins_with`, `between`, `>`, `>=`, `<`, `<=`
- Filter ops: `=, !=, >, >=, <, <=, begins_with, contains, attribute_exists, attribute_not_exists`
- Projection expressions
- Asc/Desc via `scanIndexForward`
- Pagination via Base64-encoded `pageToken` (encodes `LastEvaluatedKey`)
- Mode: `query` (default) or `scan`
- Minimal CLI + embeddable engine

## Example JSON spec

```json
{
  "mode": "query",
  "table": "Orders",
  "index": "StatusDateIndex",
  "key": {
    "partition": { "name": "Status", "op": "=", "value": "OPEN" },
    "sort": { "name": "OrderDate", "op": "between", "from": "2025-01-01", "to": "2025-12-31" }
  },
  "filter": [
    { "path": "CustomerId", "op": "=", "value": "123" },
    { "path": "Amount", "op": ">", "value": 100 }
  ],
  "projection": ["OrderId", "Amount", "Status", "OrderDate"],
  "limit": 100,
  "scanIndexForward": false,
  "consistentRead": false,
  "pageToken": null
}
```

> To query a **different index**, just change `"index"` and align `key.partition.name` / `key.sort.name` with that index's key schema.

## Build & Run

```bash
mvn -q -DskipTests package
java -jar target/vmss-dynamodb-json-query-1.0.0.jar spec.json
```

AWS region/credentials resolve via the **default provider chain** (env vars, profiles in `~/.aws`, IAM role, etc.).

## Library Usage

```java
var engine = new com.vmss.dynaq.DynamoQueryEngine();
var result = engine.execute(specJsonString);
System.out.println(result.json()); // pretty JSON with items + next pageToken
```

## Notes
- In `query` mode, a **partition key** condition is required. Sort key is optional.
- Filters are evaluated after key conditions.
- Attribute types are inferred from JSON (string/number/boolean/array). Use strings for ISO dates.
- `scan` mode ignores `key` and uses `filter`/`projection`/`limit`/`pageToken` if provided.
