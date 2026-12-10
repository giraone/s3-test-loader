package com.giraone.s3.objectstore.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Duration;

/**
 * Model class for the S3 client properties.
 */
public class S3ClientConfigurationProperties {

    private static final int DEFAULT_MAX_ATTEMPTS = 1;
    private static final int DEFAULT_API_CALL_TIMEOUT_SECONDS = 60;
    private static final int DEFAULT_API_CALL_ATTEMPT_TIMEOUT_SECONDS = 30;
    private static final int DEFAULT_CONNECTION_TIMEOUT_SECONDS = 2;
    private static final int DEFAULT_CONNECTION_ACQUISITION_TIMEOUT_SECONDS = 60;
    private static final int DEFAULT_SOCKET_TIMEOUT_SECONDS = 30;

    //--- General S3 properties ----------------------------------------------------------------------------------------

    private String endpoint;
    private String region;
    private String accessKey;
    private String secretKey;

    /**
     * Timeout for the entire call, including all retry attempts.
     */
    @JsonIgnore
    private Duration apiCallTimeout = Duration.ofSeconds(DEFAULT_API_CALL_TIMEOUT_SECONDS);
    /**
     * Timeout for a single HTTP attempt.
     */
    @JsonIgnore
    private Duration apiCallAttemptTimeout = Duration.ofSeconds(DEFAULT_API_CALL_ATTEMPT_TIMEOUT_SECONDS);
    /**
     * Socket read/write timeout of the HTTP client.
     */
    @JsonIgnore
    private Duration socketTimeout = Duration.ofSeconds(DEFAULT_SOCKET_TIMEOUT_SECONDS);
    @JsonIgnore
    private Duration connectionTimeout = Duration.ofSeconds(DEFAULT_CONNECTION_TIMEOUT_SECONDS);
    @JsonIgnore
    private Duration connectionAcquisitionTimeout = Duration.ofSeconds(DEFAULT_CONNECTION_ACQUISITION_TIMEOUT_SECONDS);
    /**
     * Maximum number of pooled HTTP connections.
     */
    private int maxConnections = Math.min(Runtime.getRuntime().availableProcessors() * 2, 16);
    /**
     * Maximum number of total attempts (including the initial attempt).
     */
    private int maxAttempts = DEFAULT_MAX_ATTEMPTS;

    //--- Only for this service ----------------------------------------------------------------------------------------

    private String bucketForSmokeTest = "test";
    private String bucketForLoadTest = "load";
    private String folderForSmokeTest = "test";
    private String folderForLoadTest = "load";
    private boolean prefixWithBucketName;
    private boolean createBucket;

    //--- GETTER/SETTER ------------------------------------------------------------------------------------------------

    public S3ClientConfigurationProperties() {
        super();
    }

    //--- General S3 properties ----------------------------------------------------------------------------------------

    public String getEndpoint() {
        return endpoint;
    }

    public String getRegion() {
        return region;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public Duration getApiCallTimeout() {
        return apiCallTimeout;
    }

    public Duration getApiCallAttemptTimeout() {
        return apiCallAttemptTimeout;
    }

    public Duration getSocketTimeout() {
        return socketTimeout;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    public Duration getConnectionAcquisitionTimeout() {
        return connectionAcquisitionTimeout;
    }

    public int getMaxConnections() {
        return maxConnections;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }
    //--- Only for this service ----------------------------------------------------------------------------------------

    public String getBucketForSmokeTest() {
        return bucketForSmokeTest;
    }

    public String getBucketForLoadTest() {
        return bucketForLoadTest;
    }

    public String getFolderForSmokeTest() {
        return folderForSmokeTest;
    }

    public String getFolderForLoadTest() {
        return folderForLoadTest;
    }

    public boolean isPrefixWithBucketName() {
        return prefixWithBucketName;
    }

    public boolean isCreateBucket() {
        return createBucket;
    }
}