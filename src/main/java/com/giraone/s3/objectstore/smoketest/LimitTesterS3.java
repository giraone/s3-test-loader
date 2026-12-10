package com.giraone.s3.objectstore.smoketest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.giraone.s3.objectstore.authentication.Authenticator;
import com.giraone.s3.objectstore.config.ObjectStorageEnvironment;
import com.giraone.s3.objectstore.service.EnhancedObjectStorageService;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.lang.System.out;

/**
 * Some basic tests for limits in S3 implementations, e.g. metadata size.
 */
public class LimitTesterS3 {

    private final boolean TRACE = false;

    private String bucketName;
    private String containerName;

    private LimitTesterS3() {
        super();
    }

    private void setBucketName(String bucketName) {
        this.bucketName = bucketName;
    }

    private void setContainerName(String containerName) {
        this.containerName = containerName;
    }

    private PutObjectResponse createContainer(EnhancedObjectStorageService es, String bucketName, String containerName) {
        PutObjectResponse result = es.createContainer(bucketName, containerName);
        if (result == null) {
            throw new IllegalStateException("Cannot create container \"" + containerName + "\" in bucket \"" + bucketName + "\"!");
        }
        return result;
    }

    private PutObjectResponse createDocumentAndVerifyMetaData(EnhancedObjectStorageService es, String bucketName,
                                                              String containerName, String documentName, Map<String, String> userMetadataIn) {
        String objectPath = containerName + "/" + documentName;

        ObjectMapper objectMapper = new ObjectMapper();
        String jsonIn;
        try {
            jsonIn = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(userMetadataIn);
        } catch (JsonProcessingException e1) {
            e1.printStackTrace();
            return null;
        }
        if (TRACE) {
            System.out.println(jsonIn);
            System.out.println("Size = " + jsonIn.length());
        }

        PutObjectResponse result = createDocument(es, bucketName, objectPath, userMetadataIn);

        Map<String, String> userMetadataOut;
        try {
            userMetadataOut = es.readMetaData(bucketName, objectPath);
        } catch (SdkException s3e) {
            s3e.printStackTrace();
            System.err.println(s3e.rawMessage());
            throw new IllegalStateException("Cannot fetch metadata of document \"" + objectPath + "\" in bucket \"" + bucketName + "\"!");
        } catch (Exception e) {
            e.printStackTrace();
            throw new IllegalStateException("Cannot fetch metadata of document \"" + objectPath + "\" in bucket \"" + bucketName + "\"!");
        }

        String jsonOut;
        try {
            jsonOut = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(userMetadataOut);
        } catch (JsonProcessingException e1) {
            e1.printStackTrace();
            return null;
        }
        if (TRACE) {
            System.out.println(jsonOut);
            System.out.println("Size = " + jsonOut.length());
        }

        if (!mapsAreEquals(userMetadataIn, userMetadataOut)) {
            throw new IllegalStateException("User data differs!");
        }
        return result;
    }

    private PutObjectResponse createDocument(EnhancedObjectStorageService es, String bucketName,
                                             String objectPath, Map<String, String> userMetadataIn) {
        File file;
        try {
            file = createSampleFile();
        } catch (IOException e) {
            e.printStackTrace();
            throw new IllegalStateException("Cannot create test file!");
        }

        PutObjectResponse result;
        try {
            result = es.createDocumentFromFile(bucketName, objectPath, userMetadataIn, file);
        } catch (SdkException s3e) {
            s3e.printStackTrace();
            throw new IllegalStateException("Cannot fetch metadata of document \"" + objectPath + "\" in bucket \"" + bucketName + "\"!");
        } catch (Exception e) {
            e.printStackTrace();
            throw new IllegalStateException("Cannot create document \"" + objectPath + "\" in bucket \"" + bucketName + "\"! ");
        }
        return result;
    }

    private void initTestContainer(EnhancedObjectStorageService es) {
        S3Client objectStorageService = es.getObjectStorageService();

        Bucket theBucket = null;
        for (Bucket bucket : objectStorageService.listBuckets().buckets()) {
            if (bucket.name().equals(this.bucketName)) {
                theBucket = bucket;
                System.out.println("Found bucket \"" + this.bucketName + "\".");
                break;
            }
        }
        if (theBucket == null) {
            throw new IllegalArgumentException("No bucket \"" + this.bucketName + "\"!");
        }

        ListObjectsRequest listObjectsRequest = ListObjectsRequest.builder()
            .bucket(this.bucketName)
            .delimiter("/")
            .maxKeys(1) // Only 1 to prove existence
            .prefix(this.containerName + "/")
            .build();
        ListObjectsResponse objects = objectStorageService.listObjects(listObjectsRequest);
        boolean found = !objects.contents().isEmpty();

        if (!found) {
            this.createContainer(es, bucketName, containerName);
            System.out.println("Container \"" + this.containerName + "\" created.");
        } else {
            System.out.println("Container \"" + this.containerName + "\" found.");
        }
    }

    /**
     * Test how big metadata on objects can be.
     */
    private void testMetaDataLimit(EnhancedObjectStorageService es) {
        initTestContainer(es);

        try {
            Map<String, String> userMetadataIn = new HashMap<>();
            for (int i = 0; i < 43; i++)
            // 42 geht. 43: AmazonS3Exception: Your metadata headers exceed the maximum allowed metadata size
            {
                String key = "userdata-" + String.format("%010d", i);
                String value = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789";
                System.out.println("Probing with size " + (i * (key + value).length()));
                userMetadataIn.put(key, value);
            }
            String documentName = "test.txt";
            PutObjectResponse ret = this.createDocumentAndVerifyMetaData(es, bucketName, containerName, documentName, userMetadataIn);
            if (ret != null) {
                System.out.println("Document \"" + documentName + "\" created. ETag = " + ret.eTag());
            }
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
    }
	
/*
# Mit Index 
Duration = 302872 msecs. #Docs = 10000. Avg = 30
DocumentCreation
Count   = 10000
Average = 32.885719227833164 msecs

# Ohne Index
Duration = 293035 msecs. #Docs = 10000. Avg = 29
DocumentCreation
Count   = 10000
Average = 34.009637049888084 msecs
	 */

    /**
     * Prepare test bed for metadata search - create lots of documents with metadata that is indexed
     */
    private void prepareMetaDataSearch(EnhancedObjectStorageService es) {
        initTestContainer(es);

        int startNr = 1000;
        int endNr = 100000;

        String[] status = new String[]{"OPEN", "INWORK", "CLOSED"};
        String[] tags1 = new String[]{"XXS", "XS", "S", "M", "L", "XL", "XXL"};
        String[] tags2 = new String[]{"red", "green", "blue", "yellow", "brown", "magenta", "black", "white"};
        String[] titles = new String[]{"rechnung", "mahnung", "lieferschein", "angebot", "spende"};

        long start = System.currentTimeMillis();
        for (int i = startNr; i < endNr; i++) {
            Map<String, String> userMetadataIn = new HashMap<>();
            userMetadataIn.put("status", status[i % status.length]);
            userMetadataIn.put("tag01", tags1[i % tags1.length]);
            userMetadataIn.put("tag02", tags2[i % tags2.length]);
            userMetadataIn.put("taxyear", Integer.toString(2000 + i % 16));
            userMetadataIn.put("title", titles[i % titles.length]);

            String objectPath = containerName + "/test-" + String.format("%08d", i) + ".txt";

            if (i % 100 == 0) {
                System.out.println(objectPath);
            }
            this.createDocument(es, bucketName, objectPath, userMetadataIn);
        }

        long end = System.currentTimeMillis();

        System.out.println("Duration = " + (end - start) + " msecs. #Docs = " + (endNr - startNr) + ". Avg = " + (end - start) / (endNr - startNr));
    }

    private void testPagingWithMarkerV2(EnhancedObjectStorageService es) {
        S3Client objectStorageService = es.getObjectStorageService();

        initTestContainer(es);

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
            System.out.println("Query with continuationToken \"" + continuationToken + "\"");
            result = objectStorageService.listObjectsV2(request);
            List<S3Object> summaries = result.contents();
            System.out.println(" Next Continuation Token : " + result.nextContinuationToken());
            System.out.println(" Nr. of objects with marker \"" + marker + "\" = " + summaries.size());

            if (!summaries.isEmpty()) {
                System.out.println(" first key is \"" + summaries.getFirst().key() + "\"");
            }

            continuationToken = result.nextContinuationToken();
        }
        while (Boolean.TRUE.equals(result.isTruncated()));
    }

    /**
     * Test paging with marker and max-keys.
     */
    private void testPagingWithMarker(EnhancedObjectStorageService es) {
        S3Client objectStorageService = es.getObjectStorageService();

        initTestContainer(es);

        int pageSize = 100;
        // We want only a certain container, not others
        String prefix = this.containerName + "/";
        // We want only the objects beginning with this name
        String marker = this.containerName + "/test-000008";

        try {
            System.out.println("Listing objects");

            String nextMarker = marker;
            int loop = 0;
            ListObjectsResponse listing;

            do {
                ListObjectsRequest req = ListObjectsRequest.builder()
                    .bucket(bucketName)
                    .marker(nextMarker)
                    .maxKeys(pageSize)
                    .prefix(prefix)
                    .build();
                listing = objectStorageService.listObjects(req);

                for (S3Object objectSummary : listing.contents()) {
                    System.out.println(" - " + (loop) + " " + objectSummary.key() + "  " + "(size = " + objectSummary.size() + ")");
                }
                // NextMarker is only returned with a delimiter, so fall back to the last key
                if (listing.nextMarker() != null) {
                    nextMarker = listing.nextMarker();
                } else if (!listing.contents().isEmpty()) {
                    nextMarker = listing.contents().getLast().key();
                }

                loop++;
            }
            while (Boolean.TRUE.equals(listing.isTruncated()));
        } catch (SdkServiceException sse) {
            out.println("Caught an SdkServiceException, which means your request made it "
                + "to Amazon S3, but was rejected with an error response for some reason.");
            out.println("Error Message:    " + sse.getMessage());
            out.println("HTTP Status Code: " + sse.statusCode());
            out.println("Request ID:       " + sse.requestId());
            sse.printStackTrace();
        } catch (SdkException se) {
            out.println("Caught an SdkException, which means the client encountered "
                + "a serious internal problem while trying to communicate with S3, "
                + "such as not being able to access the network.");
            out.println("Error Message:    " + se.getMessage());
            out.println("Retryable:        " + se.retryable());
        }
    }

    //------------------------------------------------------------------------------------------------------

    private static boolean mapsAreEquals(Map<String, String> m1, Map<String, String> m2) {
        for (String k : m1.keySet()) {
            if (!m1.get(k).equals(m2.get(k))) {
                System.err.println("1=>2: " + k + " " + m1.get(k) + " != " + m2.get(k));
                return false;
            }
        }
        for (String k : m2.keySet()) {
            if (!m2.get(k).equals(m1.get(k))) {
                System.err.println("2=>1: " + k + " " + m2.get(k) + " != " + m1.get(k));
                return false;
            }
        }
        return true;
    }

    private static File createSampleFile() throws IOException {
        File file = File.createTempFile("aws-java-sdk-", ".txt");
        file.deleteOnExit();
        Writer writer = new OutputStreamWriter(new FileOutputStream(file));
        writer.write("abcdefghijklmnopqrstuvwxyz\n");
        writer.write("01234567890112345678901234\n");
        writer.write("!@#$%^&*()-=[]{};':',.<>/?\n");
        writer.write("01234567890112345678901234\n");
        writer.write("abcdefghijklmnopqrstuvwxyz\n");
        writer.close();
        return file;
    }

    static void main(String[] args) throws Exception {

        ObjectStorageEnvironment env = new ObjectStorageEnvironment();
        String resourcePath = "res:s3/cred.json";
        env.readFromFileOrResource(resourcePath);

        LimitTesterS3 limitTester = new LimitTesterS3();
        limitTester.setBucketName(env.getS3ClientConfigurationProperties().getBucketForSmokeTest());
        limitTester.setContainerName(env.getS3ClientConfigurationProperties().getFolderForSmokeTest());

        S3Client objectStorageService = Authenticator.s3Client(env);
        EnhancedObjectStorageService es = new EnhancedObjectStorageService(objectStorageService);

        limitTester.testMetaDataLimit(es);

        //limitTester.prepareMetaDataSearch(es);

        limitTester.testPagingWithMarkerV2(es);

        limitTester.testPagingWithMarker(es);
    }
}
