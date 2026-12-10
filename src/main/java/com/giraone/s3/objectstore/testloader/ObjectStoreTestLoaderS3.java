package com.giraone.s3.objectstore.testloader;

import com.giraone.s3.objectstore.authentication.Authenticator;
import com.giraone.s3.objectstore.config.ObjectStorageEnvironment;
import com.giraone.s3.objectstore.smoketest.SmokeTesterS3;
import com.giraone.s3.objectstore.testdata.DocumentMetaData;
import com.giraone.s3.objectstore.testdata.TestConfig;
import io.micrometer.core.instrument.Timer;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.File;
import java.util.List;
import java.util.Map;

public class ObjectStoreTestLoaderS3 extends ObjectStoreTestLoaderBase {

    private final ThreadLocal<S3Client> objectStorageService = new ThreadLocal<>();

    private ObjectStoreTestLoaderS3() {
        super();
    }

    private S3Client getObjectStorageService() {
        if (this.objectStorageService.get() == null) {
            this.objectStorageService.set(this.init());
        }
        return this.objectStorageService.get();
    }

    private S3Client init() {
        if (this.env == null) {
            throw new IllegalStateException("init() called without valid environment!");
        }
        return Authenticator.s3Client(this.env);
    }

    String createDocument(String rootContainerName, String objectPath, File jsonFile, File pdfFile) {

        DocumentMetaData metaData;
        try {
            metaData = this.parseFile(jsonFile);
        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }

        // Version with UUID as object name
        // String objectName = metaData.getUuid() + ".pdf";

        // Version with human readable name as object name
        String objectName = metaData.getTitle();

        Map<String, String> objectMetaDataMap = this.buildObjectMetaData(metaData);

        final Timer.Sample sample = Timer.start(metrics);

        String eTag;
        try {
            PutObjectResponse result = getObjectStorageService().putObject(
                PutObjectRequest.builder()
                    .bucket(this.testConfig.getBucketName())
                    .key(prefixWithBucket(rootContainerName + "/" + objectPath + "/" + objectName))
                    .contentType("application/pdf")
                    .contentLength(pdfFile.length())
                    .metadata(objectMetaDataMap)
                    .build(),
                RequestBody.fromFile(pdfFile));
            eTag = result.eTag();
        } catch (AwsServiceException e) {
            e.printStackTrace();
            return null;
        } finally {
            sample.stop(monitorDocumentUpload);
        }

        return eTag;
    }

    boolean createContainer(int containerIndex) {

        String rootContainer = testConfig.getRootContainerName();
        String containerName = testConfig.getDynamicConfigGenerator().buildContainerName(containerIndex);

        printState(" createContainer START " + containerIndex + " " + containerName);

        final Timer.Sample sample = Timer.start(metrics);

        try {
            PutObjectRequest objectRequest = PutObjectRequest.builder()
                .bucket(testConfig.getBucketName())
                .key(prefixWithBucket(rootContainer + "/" + containerName + "/"))
                .contentType("application/directory")
                .contentLength(0L)
                .build();

            try {
                PutObjectResponse result = getObjectStorageService().putObject(objectRequest, RequestBody.empty());
                if (result.eTag() != null) {
                    resultInfo.addContainerResultOk();
                    return true;
                } else {
                    resultInfo.addContainerResultError(-1, "No ETag returned for container \"" + containerName + "\"");
                    return false;
                }
            } catch (AwsServiceException ase) {
                resultInfo.addContainerResultError(ase.statusCode(), ase.awsErrorDetails().errorMessage());
                return false;
            }
        } finally {
            sample.stop(monitorContainerCreation);
        }
    }

    boolean checkRootContainer(String rootContainerName) {

        String checkedName = prefixWithBucket(rootContainerName + "/");
        System.out.println("checkRootContainer " + rootContainerName + " in bucket " + this.testConfig.getBucketName()
            + " using path \"" + checkedName + "\"");
        ListObjectsRequest request = ListObjectsRequest.builder()
            .bucket(this.testConfig.getBucketName())
            .prefix(checkedName)
            .build();
        ListObjectsResponse objectListing = this.getObjectStorageService().listObjects(request);
        List<S3Object> objectSummaries = objectListing.contents();

        System.out.println("Number of existing top level containers: " + objectSummaries.size());

        final String rootContainerNameWithSlash = prefixWithBucket(rootContainerName + "/");
        S3Object anyObjectInContainer = objectSummaries.stream().filter(c -> c.key().startsWith(rootContainerNameWithSlash)).findAny().orElse(null);
        return anyObjectInContainer != null;
    }

    private String prefixWithBucket(String path) {
        return prefixWithBucket(testConfig.getBucketName(), path);
    }

    private String prefixWithBucket(String bucketName, String path) {
        if (env.getS3ClientConfigurationProperties().isPrefixWithBucketName()) {
            return bucketName + "/" + path;
        } else {
            return path;
        }
    }

    static void main(String[] args) throws Exception {
        TestConfig testConfig = parseCli(args);
        if (testConfig == null) {
            System.exit(1);
        }

        ObjectStorageEnvironment env = new ObjectStorageEnvironment();
        System.out.println(testConfig.getPropertiesPath());
        env.readFromFileOrResource(testConfig.getPropertiesPath());
        System.out.println(env.toJsonString());

        if (SmokeTesterS3.class.equals(testConfig.getTestRunner())) {
            SmokeTesterS3.run(testConfig);
            return;
        }

        if (testConfig.getBucketName() == null || testConfig.getBucketName().trim().isEmpty()) {
            testConfig.setBucketName(env.getS3ClientConfigurationProperties().getBucketForLoadTest());
        }
        if (testConfig.getRootContainerName() == null || testConfig.getRootContainerName().trim().isEmpty()) {
            testConfig.setRootContainerName(env.getS3ClientConfigurationProperties().getFolderForLoadTest());
        }
        ObjectStoreTestLoaderS3 testLoader = new ObjectStoreTestLoaderS3();
        testLoader.run(testConfig, env);

        printState("FINISHED");
    }
}