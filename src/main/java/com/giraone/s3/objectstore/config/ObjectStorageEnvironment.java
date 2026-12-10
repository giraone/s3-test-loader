package com.giraone.s3.objectstore.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.giraone.s3.common.TextFileReader;

import java.io.File;

/**
 * Value object for credentials and information about the Object Storage,
 */
public class ObjectStorageEnvironment {
    private S3ClientConfigurationProperties s3ClientConfigurationProperties;

    public S3ClientConfigurationProperties getS3ClientConfigurationProperties() {
        return s3ClientConfigurationProperties;
    }

    public void readFromFileOrResource(String path) throws Exception {

        if (path.startsWith("res:")) {
            this.s3ClientConfigurationProperties = (S3ClientConfigurationProperties) TextFileReader
                .readJsonFileFromResource(path.substring(4), S3ClientConfigurationProperties.class);
        } else {
            this.s3ClientConfigurationProperties = (S3ClientConfigurationProperties) TextFileReader
                .readJsonFileFromPath(new File(path), S3ClientConfigurationProperties.class);
        }
    }

    public String toJsonString() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(this.s3ClientConfigurationProperties);
    }
}