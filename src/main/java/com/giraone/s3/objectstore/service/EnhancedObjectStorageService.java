package com.giraone.s3.objectstore.service;

import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.io.File;
import java.util.Map;

/**
 * Intended to provide high level service operations on top of S3.
 */
public class EnhancedObjectStorageService {
    private final S3Client objectStorageService;

    public EnhancedObjectStorageService(S3Client objectStorageService) {
        super();
        this.objectStorageService = objectStorageService;
    }

    public S3Client getObjectStorageService() {
        return objectStorageService;
    }

    public PutObjectResponse createContainer(String bucketName, String containerName) {
        PutObjectRequest objectRequest = PutObjectRequest.builder()
            .bucket(bucketName)
            .key(containerName + "/")
            .contentType("application/directory")
            .contentLength(0L)
            .build();
        try {
            return this.objectStorageService.putObject(objectRequest, RequestBody.empty());
        } catch (SdkException ase) {
            ase.printStackTrace();
            return null;
        }
    }

    public PutObjectResponse createDocumentFromFile(String bucketName, String objectPath, Map<String, String> userMetadata, File file) {
        PutObjectRequest request = PutObjectRequest.builder()
            .bucket(bucketName)
            .key(objectPath)
            .contentType("text/plain")
            .contentLength(file.length())
            .metadata(userMetadata)
            .build();
        return this.objectStorageService.putObject(request, RequestBody.fromFile(file));
    }

    public Map<String, String> readMetaData(String bucketName, String objectPath) {
        return this.objectStorageService.headObject(
            HeadObjectRequest.builder().bucket(bucketName).key(objectPath).build()).metadata();
    }
}
