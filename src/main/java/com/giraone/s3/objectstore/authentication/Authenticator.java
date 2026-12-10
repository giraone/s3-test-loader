package com.giraone.s3.objectstore.authentication;

import com.giraone.s3.objectstore.config.ObjectStorageEnvironment;
import com.giraone.s3.objectstore.config.S3ClientConfigurationProperties;
import com.giraone.s3.objectstore.metrics.S3MicrometerMetricPublisher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.SdkSystemSetting;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.utils.StringUtils;

import java.net.URI;

public class Authenticator {
    private Authenticator() {
    }

    public static S3Client s3Client(
        final ObjectStorageEnvironment objectStorageEnvironment) {

        final S3ClientConfigurationProperties s3props = objectStorageEnvironment.getS3ClientConfigurationProperties();
        final AwsCredentialsProvider credentialsProvider;
        if (StringUtils.isBlank(s3props.getAccessKey())) {
            credentialsProvider = DefaultCredentialsProvider.builder().build();
        } else {
            credentialsProvider = () -> AwsBasicCredentials.create(s3props.getAccessKey(), s3props.getSecretKey());
        }
        final MeterRegistry meterRegistry = new SimpleMeterRegistry();

        System.setProperty(SdkSystemSetting.AWS_REQUEST_CHECKSUM_CALCULATION.property(), "WHEN_REQUIRED");
        final SdkHttpClient httpClient = Apache5HttpClient.builder()
            .socketTimeout(s3props.getSocketTimeout())
            .connectionTimeout(s3props.getConnectionTimeout())
            .connectionAcquisitionTimeout(s3props.getConnectionAcquisitionTimeout())
            .maxConnections(s3props.getMaxConnections())
            .build();
        S3ClientBuilder builder = S3Client.builder()
            .httpClient(httpClient)
            .region(Region.of(s3props.getRegion() == null ? "default" : s3props.getRegion()))
            .credentialsProvider(credentialsProvider)
            .forcePathStyle(true)
            .overrideConfiguration(ClientOverrideConfiguration.builder()
                .apiCallTimeout(s3props.getApiCallTimeout())
                .apiCallAttemptTimeout(s3props.getApiCallAttemptTimeout())
                .addMetricPublisher(new S3MicrometerMetricPublisher(meterRegistry))
                .retryStrategy(AwsRetryStrategy.standardRetryStrategy()
                    .toBuilder()
                    .maxAttempts(s3props.getMaxAttempts())
                    .build())
                .build());
        if (s3props.getEndpoint() != null) {
            builder = builder.endpointOverride(URI.create(s3props.getEndpoint()));
        }
        return builder.build();
    }

        /*
        if (serviceProperties.isSignerOverwrite()) {
            clientConfiguration.setSignerOverride("S3SignerType");
        }
        */

           /*
        return AmazonS3ClientBuilder
                .standard()
                .withEndpointConfiguration(
                        new AwsClientBuilder.EndpointConfiguration(
                                s3ClientConfigurationProperties.getEndpoint(),
                                s3ClientConfigurationProperties.getRegion()))
                .withClientConfiguration(clientConfiguration)
                .withCredentials(new AWSStaticCredentialsProvider(awsCredentials))
                .withPathStyleAccessEnabled(true) // virtual-host vs. path-style
                //.withPayloadSigningEnabled(true) // Default=false: Full payload signing can be expensive, if transferring large payloads in a single chunk.
                .withChunkedEncodingDisabled(true) // Default=false: Enabling this option has performance implications since the checksum for the payload will have
                // to be pre-calculated before sending the data.
                .build();
                */
}