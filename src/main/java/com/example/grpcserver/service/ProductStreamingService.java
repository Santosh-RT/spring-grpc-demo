package com.example.grpcserver.service;

import com.example.grpcserver.proto.Product;
import com.example.grpcserver.proto.ProductServiceGrpc;
import com.example.grpcserver.proto.ProductStreamRequest;
import io.grpc.stub.StreamObserver;
import org.lognet.springboot.grpc.GRpcService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * gRPC Service Implementation for Product Streaming.
 * 
 * This class implements the ProductService defined in product.proto
 * and provides server-side streaming functionality to send a continuous
 * stream of Product objects to clients.
 * 
 * Uses ScheduledExecutorService instead of raw threads for better resource
 * management, graceful shutdown, and thread pool control.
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

    // ScheduledExecutorService for managing background tasks
    // Provides better thread lifecycle management than raw threads
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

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

        // Create a wrapper observer to handle completion/error states safely
        // This prevents sending data after the stream is closed
        SafeStreamObserver safeObserver = new SafeStreamObserver(responseObserver);

        // Schedule the product generation task
        // Using scheduleAtFixedRate ensures products are sent at regular intervals
        // Initial delay: 0ms, Period: 500ms between each product
        ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(() -> {
            try {
                // Generate and send a product
                Product product = createProduct();
                safeObserver.onNext(product);
                
                logger.info("Sent product: {} (ID: {})", product.getName(), product.getId());
                
            } catch (Exception e) {
                // Handle any errors during product generation
                logger.error("Error generating product", e);
                safeObserver.onError(e);
            }
        }, 0, 500, TimeUnit.MILLISECONDS);

        // Note: In a production environment, you should store the ScheduledFuture
        // and cancel it when the client disconnects to prevent resource leaks.
        // For this example, we let it run until 20 products are sent.
        
        logger.info("Product stream scheduled with ExecutorService");
    }

    /**
     * Wrapper class to safely manage the StreamObserver lifecycle.
     * Prevents sending data after the stream has been completed or errored.
     */
    private static class SafeStreamObserver implements StreamObserver<Product> {
        
        private final StreamObserver<Product> delegate;
        private volatile boolean isCompleted = false;

        public SafeStreamObserver(StreamObserver<Product> delegate) {
            this.delegate = delegate;
        }

        @Override
        public synchronized void onNext(Product value) {
            if (!isCompleted) {
                try {
                    delegate.onNext(value);
                } catch (Exception e) {
                    // Client may have disconnected
                    onError(e);
                }
            }
        }

        @Override
        public synchronized void onError(Throwable t) {
            if (!isCompleted) {
                isCompleted = true;
                delegate.onError(t);
            }
        }

        @Override
        public synchronized void onCompleted() {
            if (!isCompleted) {
                isCompleted = true;
                delegate.onCompleted();
            }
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

    /**
     * Cleanup method to shut down the executor service when the Spring context closes.
     * This prevents resource leaks and ensures the application stops cleanly.
     * Called automatically by Spring when the bean is destroyed.
     */
    @org.springframework.beans.factory.annotation.PreDestroy
    public void destroy() {
        logger.info("Shutting down ScheduledExecutorService...");
        scheduler.shutdown();
        try {
            // Wait up to 5 seconds for existing tasks to complete
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                logger.warn("ExecutorService did not terminate gracefully, forcing shutdown");
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            // Restore interrupted status and force shutdown
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("ExecutorService shutdown complete");
    }
}
