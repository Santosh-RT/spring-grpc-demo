package com.example.grpcserver.service;

import com.example.grpcserver.proto.Product;
import com.example.grpcserver.proto.ProductServiceGrpc;
import com.example.grpcserver.proto.ProductStreamRequest;
import io.grpc.stub.StreamObserver;
import org.lognet.springboot.grpc.GRpcService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * gRPC Service Implementation for Product Streaming.
 * 
 * This class implements the ProductService defined in product.proto
 * and provides server-side streaming functionality to send a continuous
 * stream of Product objects to clients.
 * 
 * @GRpcService annotation registers this class as a gRPC service bean
 * with the Spring Boot gRPC server.
 */
@GRpcService
public class ProductStreamingService extends ProductServiceGrpc.ProductServiceImplBase {

    private static final Logger logger = LoggerFactory.getLogger(ProductStreamingService.class);

    // Atomic counter to generate unique product IDs
    // AtomicInteger is used for thread-safe increment operations
    private final AtomicInteger productIdCounter = new AtomicInteger(0);

    // Sample product names for demonstration
    private static final String[] PRODUCT_NAMES = {
        "Laptop", "Smartphone", "Tablet", "Headphones", "Smartwatch",
        "Camera", "Speaker", "Monitor", "Keyboard", "Mouse",
        "Printer", "Router", "Hard Drive", "USB Drive", "Webcam"
    };

    // Sample product categories
    private static final String[] CATEGORIES = {
        "Electronics", "Computers", "Mobile Devices", "Audio", "Wearables",
        "Photography", "Accessories", "Networking", "Storage"
    };

    /**
     * Server-side streaming method to generate a stream of Products.
     * 
     * This method is called when a client invokes the GetProductStream RPC.
     * It sends multiple Product messages to the client over a single connection.
     * 
     * @param request The incoming request (empty in this case)
     * @param responseObserver The observer used to send responses back to the client
     */
    @Override
    public void getProductStream(ProductStreamRequest request, 
                                  StreamObserver<Product> responseObserver) {
        
        logger.info("Client connected - Starting product stream");

        // Create a ProductGenerator that will produce products and send them via the observer
        ProductGenerator generator = new ProductGenerator(responseObserver);

        // Start the generation in a separate thread to avoid blocking
        // This allows the stream to run asynchronously
        Thread streamThread = new Thread(generator);
        streamThread.start();

        logger.info("Product stream started in background thread");
    }

    /**
     * Inner class responsible for generating and sending Product objects.
     * Implements Runnable so it can be executed in a separate thread.
     */
    private class ProductGenerator implements Runnable {

        private final StreamObserver<Product> responseObserver;
        private volatile boolean isRunning = true;

        /**
         * Constructor to initialize the generator with the response observer.
         * 
         * @param responseObserver The gRPC stream observer for sending products to client
         */
        public ProductGenerator(StreamObserver<Product> responseObserver) {
            this.responseObserver = responseObserver;
        }

        /**
         * Main generation loop that creates and sends products continuously.
         * Generates 20 products then completes the stream.
         */
        @Override
        public void run() {
            try {
                // Generate 20 products for demonstration
                // In a real application, this could be infinite or based on business logic
                for (int i = 0; i < 20 && isRunning; i++) {
                    // Create a new product with generated data
                    Product product = createProduct();

                    // Send the product to the client via onNext()
                    // This pushes one item down the stream
                    responseObserver.onNext(product);

                    logger.info("Sent product: {} (ID: {})", product.getName(), product.getId());

                    // Add a small delay between products to simulate real-time streaming
                    // In production, this delay would depend on your use case
                    try {
                        Thread.sleep(500); // 500ms delay between products
                    } catch (InterruptedException e) {
                        // Restore interrupted status
                        Thread.currentThread().interrupt();
                        logger.warn("Stream interrupted, stopping generation");
                        break;
                    }
                }

                // Call onCompleted() to signal the end of the stream
                // This tells the client that no more products will be sent
                responseObserver.onCompleted();
                logger.info("Product stream completed successfully");

            } catch (Exception e) {
                // If an error occurs, call onError() to notify the client
                // This terminates the stream with an error status
                logger.error("Error during product streaming", e);
                responseObserver.onError(
                    io.grpc.Status.INTERNAL
                        .withDescription("Failed to generate product stream")
                        .withCause(e)
                        .asRuntimeException()
                );
            }
        }

        /**
         * Creates a Product object with generated data.
         * 
         * This method demonstrates how to build protobuf messages
         * using the builder pattern generated from the .proto file.
         * 
         * @return A fully populated Product object
         */
        private Product createProduct() {
            // Increment the counter to get a unique ID
            int id = productIdCounter.incrementAndGet();

            // Select product name and category using modulo operation
            // This cycles through the arrays for variety
            String name = PRODUCT_NAMES[id % PRODUCT_NAMES.length];
            String category = CATEGORIES[id % CATEGORIES.length];

            // Generate a price between 10.0 and 1000.0
            double price = Math.round((Math.random() * 990 + 10) * 100.0) / 100.0;

            // Build and return the Product message
            // Using the builder pattern from the generated protobuf class
            return Product.newBuilder()
                    .setId(id)
                    .setName(name)
                    .setPrice(price)
                    .setCategory(category)
                    .build();
        }
    }
}
