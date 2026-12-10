package com.giraone.s3.objectstore.smoketest;

import com.giraone.s3.objectstore.authentication.Authenticator;
import com.giraone.s3.objectstore.config.ObjectStorageEnvironment;
import io.micrometer.core.instrument.MeterRegistry;
import com.giraone.s3.objectstore.config.S3ClientConfigurationProperties;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Test performance of pre-signing
 */
public class PreSignTestS3 {

    private final MeterRegistry metrics = new SimpleMeterRegistry();
    private final Timer monitorSigning = metrics.timer(PreSignTestS3.class.getName() + ".Signing");

    private final S3Client s3Client;
    private final S3Presigner presigner;
    private String bucketName;
    private String containerName;

    private PreSignTestS3(S3Client s3Client, S3Presigner presigner) {
        this.s3Client = s3Client;
        this.presigner = presigner;
    }

    private void setBucketName(String bucketName) {
        this.bucketName = bucketName;
    }

    private void setContainerName(String containerName) {
        this.containerName = containerName;
    }

    private String presign(S3Object s3Object) {

        GetObjectPresignRequest request = GetObjectPresignRequest.builder()
            .signatureDuration(Duration.ofMinutes(1))
            .getObjectRequest(GetObjectRequest.builder().bucket(bucketName).key(s3Object.key()).build())
            .build();
        return presigner.presignGetObject(request).url().toExternalForm();
    }

    private void calculatePresignedUrls() {

        int pageSize = 100;
        String prefix = this.containerName + "/";
        String marker = "";

        ListObjectsV2Response result;
        String continuationToken = null;
        do {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                .bucket(this.bucketName)
                .maxKeys(pageSize)
                .startAfter(marker)
                .prefix(prefix)
                .continuationToken(continuationToken)
                .build();
            result = s3Client.listObjectsV2(request);

            result.contents().stream()
                .filter(s -> s.key().endsWith(".pdf"))
                .forEach(s -> {
                    final Timer.Sample sample = Timer.start(metrics);
                    String url = presign(s);
                    sample.stop(monitorSigning);
                    System.out.println("Pre-signed URL is \"" + url + "\"");
                });

            continuationToken = result.nextContinuationToken();
        }
        while (Boolean.TRUE.equals(result.isTruncated()));

        printMonitorData(monitorSigning, "Signing");
    }

    private static void printMonitorData(Timer timer, String name) {
        System.out.println(name);
        System.out.println("Count   = " + timer.count());
        System.out.println("Average = " + timer.mean(TimeUnit.MILLISECONDS) + " msecs");
    }

    static void main(String[] args) throws Exception {

        ObjectStorageEnvironment env = new ObjectStorageEnvironment();
        String resourcePath = "s3/cred.json";
        env.readFromFileOrResource(resourcePath);
        S3Client s3Client = Authenticator.s3Client(env);

        S3ClientConfigurationProperties props = env.getS3ClientConfigurationProperties();
        S3Presigner.Builder presignerBuilder = S3Presigner.builder()
            .region(Region.of(props.getRegion() == null ? "default" : props.getRegion()))
            .credentialsProvider(StaticCredentialsProvider.create(
                AwsBasicCredentials.create(props.getAccessKey(), props.getSecretKey())))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
        if (props.getEndpoint() != null) {
            presignerBuilder.endpointOverride(URI.create(props.getEndpoint()));
        }

        PreSignTestS3 test = new PreSignTestS3(s3Client, presignerBuilder.build());
        test.setBucketName(props.getBucketForLoadTest());
        test.setContainerName(props.getFolderForLoadTest());

        test.calculatePresignedUrls();
    }
}
