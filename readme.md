# Spring Boot gRPC Streaming Server

A Spring Boot 4.1.1 application demonstrating **server-side streaming** with gRPC. This application generates a continuous stream of `Product` objects and sends them to connected clients.

## Project Structure

```
src/
├── main/
│   ├── java/com/example/grpcserver/
│   │   ├── GrpcStreamingServerApplication.java    # Main Spring Boot application
│   │   └── service/
│   │       └── ProductStreamingService.java       # gRPC service implementation
│   ├── proto/
│   │   └── product.proto                          # Protocol Buffer definition
│   └── resources/
│       └── application.properties                 # Application configuration
└── pom.xml                                        # Maven build configuration
```

## Features

- **Server-Side Streaming**: The server sends multiple `Product` messages to the client over a single connection
- **Auto-generated Protobuf Classes**: Maven plugin generates Java classes from `.proto` files
- **Thread-Safe ID Generation**: Uses `AtomicInteger` for unique product IDs
- **Comprehensive Logging**: Detailed logging for debugging and monitoring
- **gRPC Server Reflection**: Enabled for tool compatibility (grpcurl, BloomRPC, etc.)

## Prerequisites

- Java 21 or higher
- Maven 3.6+

## Building the Project

```bash
mvn clean install
```

This command will:
1. Clean previous builds
2. Generate Java classes from the `.proto` file
3. Compile the source code
4. Package the application into a JAR file

## Running the Application

```bash
mvn spring-boot:run
```

Or after building:

```bash
java -jar target/grpc-streaming-server-1.0.0.jar
```

The gRPC server will start on port **9090** (configurable in `application.properties`).

## How It Works

### 1. Protocol Buffer Definition (`product.proto`)

Defines the `Product` message structure and the `ProductService` with a streaming RPC method:

```protobuf
message Product {
    int32 id = 1;
    string name = 2;
    double price = 3;
    string category = 4;
}

service ProductService {
    rpc GetProductStream(ProductStreamRequest) returns (stream Product);
}
```

### 2. Service Implementation (`ProductStreamingService.java`)

- Annotated with `@GRpcService` to register as a gRPC service
- Extends `ProductServiceImplBase` (generated from proto)
- Implements `getProductStream()` method that:
  - Accepts a client connection
  - Creates a background thread for product generation
  - Sends products one-by-one using `responseObserver.onNext()`
  - Completes the stream with `responseObserver.onCompleted()`

### 3. Product Generation

The service generates 20 products with:
- Sequential unique IDs
- Random names from a predefined list
- Random categories
- Random prices between $10 and $1000
- 500ms delay between each product (simulating real-time data)

## Testing the Service

### Using grpcurl

```bash
# List available services
grpcurl -plaintext localhost:9090 list

# Describe the service
grpcurl -plaintext localhost:9090 describe com.example.grpcserver.proto.ProductService

# Call the streaming method
grpcurl -plaintext localhost:9090 com.example.grpcserver.proto.ProductService/GetProductStream
```

### Using a gRPC Client (Java Example)

```java
ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", 9090)
    .usePlaintext()
    .build();

ProductServiceGrpc.ProductServiceBlockingStub stub = 
    ProductServiceGrpc.newBlockingStub(channel);

Iterator<Product> products = stub.getProductStream(
    ProductStreamRequest.newBuilder().build()
);

while (products.hasNext()) {
    Product product = products.next();
    System.out.println("Received: " + product.getName() + " - $" + product.getPrice());
}
```

## Configuration

Edit `src/main/resources/application.properties` to customize:

- `grpc.server.port`: Change the gRPC server port (default: 9090)
- `logging.level.*`: Adjust logging verbosity
- `grpc.server.reflection.enabled`: Enable/disable server reflection

## Key Concepts Demonstrated

1. **Server-Side Streaming**: One request, multiple responses
2. **StreamObserver**: gRPC's mechanism for handling streams
3. **Protobuf Message Building**: Using generated builder classes
4. **Async Processing**: Background thread for non-blocking stream generation
5. **Error Handling**: Proper use of `onError()` for stream failures
6. **Stream Completion**: Using `onCompleted()` to signal end of stream

## Dependencies

- **Spring Boot 4.1.1**: Core framework
- **spring-boot-starter-grpc-server**: gRPC server integration
- **spring-boot-starter-webflux**: Reactive programming support
- **grpc-protobuf**: Protocol Buffers support
- **grpc-stub**: gRPC stub generation

## License

This is a demonstration project for educational purposes.
