package com.example.grpcserver;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main Spring Boot Application class for the gRPC Streaming Server.
 * 
 * This application demonstrates a server-side streaming gRPC service
 * that continuously generates and sends Product objects to clients.
 * 
 * @author Example
 */
@SpringBootApplication
public class GrpcStreamingServerApplication {

    /**
     * Main method to start the Spring Boot application.
     * 
     * The @SpringBootApplication annotation enables:
     * - @Configuration: Marks this as a configuration class
     * - @EnableAutoConfiguration: Enables Spring Boot's auto-configuration
     * - @ComponentScan: Scans for components in the current package and sub-packages
     * 
     * @param args command line arguments (not used in this example)
     */
    public static void main(String[] args) {
        // SpringApplication.run() bootstraps the application
        // It creates the ApplicationContext and starts the embedded server
        SpringApplication.run(GrpcStreamingServerApplication.class, args);
        
        // The gRPC server will automatically start on the configured port
        // Default port is 9090 unless specified otherwise in application.properties
    }
}
