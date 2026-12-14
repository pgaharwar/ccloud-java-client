# Java Client

This project contains a Java application that subscribes to a topic on a Confluent Cloud Kafka cluster and sends a sample message, then consumes it and prints the consumed record to the console.

## Prerequisites

Install a full [JDK 21](https://www.oracle.com/java/technologies/downloads/#java21) and [Apache Maven 3.9+](https://maven.apache.org/install.html). Check that `mvn -version` reports Java 21 or newer.

## Installation

You can compile this project by running the following command in the root directory of this project:

```shell
mvn clean verify
```

## Usage

Place your downloaded Confluent connection settings in `client.properties` in the project root. This file is ignored by Git; keep API credentials in that local file.

Run the application from the project root so it can find `client.properties`:

```shell
mvn compile exec:java
```

The template currently produces one sample message, then consumes continuously until you stop it with Ctrl+C. Its consumer needs topic Read and consumer-group permissions; the demo's producer-only service account cannot run that consumer step.

The build creates `target/ccloud-java-client-1.0.0.jar`. It is a thin JAR without bundled dependencies; use the Maven command above to run with the required dependencies on the classpath.

## Learn more

- For the Java client API, check out the [kafka-clients documentation](https://docs.confluent.io/platform/current/clients/javadocs/javadoc/index.html)
- Check out the full [getting started tutorial](https://developer.confluent.io/get-started/java/)
