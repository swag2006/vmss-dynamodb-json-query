package com.vmss.dynaq;

import java.nio.file.Files;
import java.nio.file.Path;

public class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("Usage: java -jar vmss-dynamodb-json-query-1.0.0.jar <spec.json>");
            System.exit(2);
        }
        String spec = Files.readString(Path.of(args[0]));
        DynamoQueryEngine engine = new DynamoQueryEngine();
        DynamoQueryResult result = engine.execute(spec);
        System.out.println(result.json());
    }
}
