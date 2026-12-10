package com.giraone.s3.objectstore.smoketest;

import com.giraone.s3.objectstore.authentication.Authenticator;
import com.giraone.s3.objectstore.config.ObjectStorageEnvironment;
import com.giraone.s3.objectstore.config.S3ClientConfigurationProperties;
import com.giraone.s3.objectstore.testdata.TestConfig;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.binary.Hex;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.*;
import java.net.URI;
import java.nio.charset.Charset;
import java.time.Duration;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.SimpleDateFormat;
import java.util.*;

import static java.lang.System.out;

/*
 * MinIO Experience
 * - The region "default" is needed
 * - Folders need / at the end
 * - The object key must include the bucket name as a prefix with bucketName/objectKey - NOT IN NEWER VERSIONS!
 * - MinIO uses Base64 encoded content MD5 digest
 * - MinIO ListObject does not list directory/folder
 * - Some feature work only, if .withChunkedEncodingDisabled(true) is used.
 * - Signature V4 should work with path style
 *
 * AWS S3 Experience
 * - Works out-of-the-box
 */
public class SmokeTesterS3 {

    private final S3Client s3Client;
    private final S3Presigner s3Presigner;
    private final S3ClientConfigurationProperties s3ClientConfigurationProperties;
    private final String bucketName;
    private final String folderName;

    private SmokeTesterS3(S3ClientConfigurationProperties s3ClientConfigurationProperties, S3Client s3Client, S3Presigner s3Presigner) {
        this.s3Presigner = s3Presigner;
        this.s3ClientConfigurationProperties = s3ClientConfigurationProperties;
        this.bucketName = s3ClientConfigurationProperties.getBucketForSmokeTest();
        this.folderName = s3ClientConfigurationProperties.getFolderForSmokeTest();
        this.s3Client = s3Client;
    }

    private void testAll() {
        long now = System.currentTimeMillis();
        String folderKey = this.folderName;
        String testObjectsPrefix = folderKey + "/text";
        String objectKey1 = testObjectsPrefix + "1-" + now + ".txt";
        String objectKey2 = testObjectsPrefix + "2-" + now + ".txt";

        // Bucket configuration stuff
        showBucketVersioningConfiguration(); // MinIO: A header you provided implies functionality that is not implemented
        showBucketTaggingConfiguration();
        showBucketAcls();

        // rustfs: ACL XML grants are not supported; use canned ACL headers or omit ACL
        // changeBucketsAcls();
        showBucketMetaData();

        // What is in the bucket?
        listSomeObjects("/" /* prefix */);
        countPrefixedObjectsOfBucket(testObjectsPrefix + "/", 10000);
        countPrefixedObjectsOfBucketOldVersion(testObjectsPrefix + "/", 10000);
        countAllObjectsOfBucket(10000);
        countAllObjectsOfBucketOldVersion(10000);

        // New objects
        createNewFolderObject(folderKey);
        createNewObjectFromFile(objectKey1);
        fetchContentAndMetaDataOfObject(objectKey1);
        fetchContentAndMetaDataOfObjectWithPresignedUrl(objectKey1);

        // Show the changes
        listSomeObjects(testObjectsPrefix);
        countPrefixedObjectsOfBucket(testObjectsPrefix, 10000);

        // Copy/Update stuff
        createCopyOfExistingObject(objectKey1, objectKey2);
        createNewVersionOfExistingObject(objectKey1);
        listVersionsOfExistingObject(objectKey1, false);
        listVersionsOfExistingObject(objectKey1, true);

        int pageSize = 100;
        int maxCount = 10000;
        listKeysWithPagingAndNextBatchOf(testObjectsPrefix, pageSize, maxCount, true);
        listKeysWithPagingAndContinuationToken(testObjectsPrefix, pageSize, maxCount, true);

        // Delete all test objects
        deleteTestObjects(testObjectsPrefix);
    }

    public static void run(TestConfig testConfig) throws Exception {

        ObjectStorageEnvironment env = new ObjectStorageEnvironment();
        env.readFromFileOrResource(testConfig.getPropertiesPath());

        S3Client s3Client = Authenticator.s3Client(env);
        S3ClientConfigurationProperties s3ClientConfigurationProperties = env.getS3ClientConfigurationProperties();

        out.println("S3Client initialized");

        S3Presigner.Builder presignerBuilder = S3Presigner.builder()
            .region(Region.of(s3ClientConfigurationProperties.getRegion() == null ? "default" : s3ClientConfigurationProperties.getRegion()))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                s3ClientConfigurationProperties.getAccessKey(), s3ClientConfigurationProperties.getSecretKey())))
            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build());
        if (s3ClientConfigurationProperties.getEndpoint() != null) {
            presignerBuilder.endpointOverride(URI.create(s3ClientConfigurationProperties.getEndpoint()));
        }

        SmokeTesterS3 tester = new SmokeTesterS3(s3ClientConfigurationProperties, s3Client, presignerBuilder.build());
        List<String> bucketNames = tester.listAllBuckets();

        if (bucketNames.isEmpty() || !bucketNames.contains(tester.bucketName)) {
            out.println("No bucket \"" + tester.bucketName + "\"");
            if (s3ClientConfigurationProperties.isCreateBucket()) {
                out.println("Creating \"" + tester.bucketName + "\"");
                tester.createBucket();
            }
        } else {
            out.println(bucketNames.size() + " buckets exist. Bucket to be used is \"" + tester.bucketName + "\"");
        }

        tester.testAll();
    }

    static void main(String[] args) throws Exception {

        TestConfig testConfig = new TestConfig();
        run(testConfig);
    }

    private void createBucket() {
        printTestCase("Create new bucket \"" + bucketName + "\"...");
        CreateBucketRequest createBucketRequest = CreateBucketRequest.builder().bucket(bucketName).build();
        CreateBucketResponse createBucketResponse = s3Client.createBucket(createBucketRequest);
        if (createBucketResponse.sdkHttpResponse().isSuccessful()) {
            out.println("Bucket \"" + bucketName + "\" created.");
        } else {
            System.err.println("Creation of bucket \"" + bucketName + "\" failed! " + createBucketResponse.sdkHttpResponse());
        }
    }

    private List<String> listAllBuckets() {
        List<String> ret = new ArrayList<>();
        try {
            printTestCase("List buckets ...");
            for (Bucket bucket : s3Client.listBuckets().buckets()) {
                out.println(" - " + bucket.name() + " CreationDate=" + bucket.creationDate());
                ret.add(bucket.name());
            }
        } catch (Exception e) {
            handleException(e);
        }
        return ret;
    }

    private void showBucketTaggingConfiguration() {
        try {
            printTestCase("Show bucket tagging");

            GetBucketTaggingResponse tagging = s3Client.getBucketTagging(
                GetBucketTaggingRequest.builder().bucket(bucketName).build());
            out.println(" - tag size was " + tagging.tagSet().size());

            for (Tag tag : tagging.tagSet()) {
                out.format(" - Tag %-20s : %s%n", tag.key(), tag.value());
            }
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void showBucketVersioningConfiguration() {
        try {
            GetBucketVersioningResponse conf = s3Client.getBucketVersioning(
                GetBucketVersioningRequest.builder().bucket(bucketName).build());
            out.println(" - was " + conf.status());

            if (conf.status() != BucketVersioningStatus.ENABLED) {
                s3Client.putBucketVersioning(PutBucketVersioningRequest.builder()
                    .bucket(bucketName)
                    .versioningConfiguration(VersioningConfiguration.builder()
                        .status(BucketVersioningStatus.ENABLED).build())
                    .build());

                conf = s3Client.getBucketVersioning(GetBucketVersioningRequest.builder().bucket(bucketName).build());
                out.println(" - is now " + conf.status());
            }
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void showBucketAcls() {
        try {
            printTestCase("Display bucket's ACLs");

            GetBucketAclResponse acl = s3Client.getBucketAcl(GetBucketAclRequest.builder().bucket(bucketName).build());
            out.println(" - Owner=" + acl.owner());
            for (Grant grant : acl.grants()) {
                Grantee grantee = grant.grantee();
                out.println(" - Grantee " + grantee.type() + ":"
                    + grantee.id() + " has permission=" + grant.permission());
            }
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void changeBucketsAcls() {
        try {
            printTestCase("Change bucket's ACLs - add one more");

            GetBucketAclResponse original = s3Client.getBucketAcl(GetBucketAclRequest.builder().bucket(bucketName).build());
            out.println(" - ACL original size = " + original.grants().size());

            List<Grant> grants = new ArrayList<>(original.grants());
            grants.add(Grant.builder()
                .grantee(Grantee.builder()
                    .type(Type.CANONICAL_USER)
                    .id(this.s3ClientConfigurationProperties.getAccessKey() + "2")
                    .build())
                .permission(Permission.READ)
                .build());
            s3Client.putBucketAcl(PutBucketAclRequest.builder()
                .bucket(bucketName)
                .accessControlPolicy(AccessControlPolicy.builder().owner(original.owner()).grants(grants).build())
                .build());

            GetBucketAclResponse changed = s3Client.getBucketAcl(GetBucketAclRequest.builder().bucket(bucketName).build());
            out.println(" - ACL changed size = " + changed.grants().size());

            printTestCase("Change bucket's ACLs - remove new one");

            s3Client.putBucketAcl(PutBucketAclRequest.builder()
                .bucket(bucketName)
                .accessControlPolicy(AccessControlPolicy.builder().owner(original.owner()).grants(original.grants()).build())
                .build());

            GetBucketAclResponse reverted = s3Client.getBucketAcl(GetBucketAclRequest.builder().bucket(bucketName).build());
            out.println(" - ACL revert size = " + reverted.grants().size());
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void showBucketMetaData() {
        try {
            printTestCase("Show bucket meta-data");
            // T.B.D.
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void listSomeObjects(String prefix) {
        try {
            printTestCase("Listing up to 10 sample object keys of bucket \"" + bucketName + "\"");

            ListObjectsRequest request = ListObjectsRequest.builder()
                .bucket(bucketName)
                .prefix(prefixWithBucket(prefix))
                //.encodingType(EncodingType.URL)
                .maxKeys(20)
                .build();

            ListObjectsResponse objects = s3Client.listObjects(request);
            int max = 10;
            for (S3Object summary : objects.contents()) {
                out.println(summary.key() + "   " + summary.owner());
                if (max-- < 0) {
                    out.println("There are more then 10 objects. Rest is skipped!");
                    break;
                }
            }
        } catch (Exception e) {
            handleException(e);
        }
    }

    private int countPrefixedObjectsOfBucket(String prefix, int limit) {
        int count = 0;

        try {
            printTestCase("Counting all objects of bucket \"" + bucketName + "\" with prefix \"" + prefix + "\" using paging (ContinuationToken)");

            int pageSize = 1000;

            ListObjectsV2Response listing;
            String continuationToken = null;

            do {
                listing = s3Client.listObjectsV2(ListObjectsV2Request.builder()
                    .bucket(bucketName)
                    .prefix(prefixWithBucket(prefix))
                    .maxKeys(pageSize)
                    .continuationToken(continuationToken)
                    .build());
                // count += listing.keyCount(); // Does not work with EMC ECS - always 0
                count += listing.contents().size();
                continuationToken = listing.nextContinuationToken();
            } while (Boolean.TRUE.equals(listing.isTruncated()) && count < limit);

            if (limit > 0 && count >= limit)
                out.println("Number of objects in bucket \"" + bucketName + "\" with prefix \"" + prefix + "\" > " + limit);
            else
                out.println("Number of objects in bucket \"" + bucketName + "\" with prefix \"" + prefix + "\" = " + count);
        } catch (Exception e) {
            handleException(e);
        }

        return count;
    }

    private int countPrefixedObjectsOfBucketOldVersion(String prefix, int limit) {
        int count = 0;

        try {
            printTestCase("Counting all objects with prefix \"" + prefix + "\" using paging (V1 list with marker)");

            int pageSize = 1000;

            ListObjectsResponse listing;
            String marker = null;

            do {
                listing = s3Client.listObjects(ListObjectsRequest.builder()
                    .bucket(bucketName)
                    .prefix(prefixWithBucket(prefix))
                    .maxKeys(pageSize)
                    .marker(marker)
                    .build());
                count += listing.contents().size();
                marker = nextMarker(listing);
            } while (Boolean.TRUE.equals(listing.isTruncated()) && count < limit);

            if (limit > 0 && count >= limit)
                out.println("Number of objects in bucket \"" + bucketName + "\" with prefix \"" + prefix + "\" > " + limit);
            else
                out.println("Number of objects in bucket \"" + bucketName + "\" with prefix \"" + prefix + "\" = " + count);
        } catch (Exception e) {
            handleException(e);
        }

        return count;
    }

    /**
     * The V1 list API only returns NextMarker with a delimiter - otherwise the last key is the next marker.
     */
    private static String nextMarker(ListObjectsResponse listing) {
        if (listing.nextMarker() != null) {
            return listing.nextMarker();
        }
        return listing.contents().isEmpty() ? null : listing.contents().get(listing.contents().size() - 1).key();
    }

    @SuppressWarnings("SameParameterValue")
    private long countAllObjectsOfBucket(int limit) {
        return countPrefixedObjectsOfBucket("", limit);
    }

    @SuppressWarnings("SameParameterValue")
    private long countAllObjectsOfBucketOldVersion(int limit) {
        return countPrefixedObjectsOfBucketOldVersion("", limit);
    }

    private void createNewFolderObject(String folderKey) {
        try {
            printTestCase("Create a new folder object \"" + bucketName + "/" + folderKey + "/");

            HashMap<String, String> userMetadata = new HashMap<>();
            userMetadata.put("document-type", "folder");
            userMetadata.put("document-date", new SimpleDateFormat("yyyy-MM-dd").format(new Date()));

            PutObjectResponse result = s3Client.putObject(PutObjectRequest.builder()
                .bucket(bucketName)
                .key(prefixWithBucket(folderKey + "/"))
                .contentType("application/directory")
                .contentLength(0L)
                .metadata(userMetadata)
                .build(), RequestBody.empty());
            out.println("Created folder object \"" + folderKey + "\" ETag = \"" + result.eTag());
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void createNewObjectFromFile(String objectKey) {
        try {
            printTestCase("Uploading a new object \"" + objectKey + "\" to S3 from a file");
            File file = createSampleFile();

            HashMap<String, String> userMetadata = new HashMap<>();
            userMetadata.put("document-type", "rechnung");
            userMetadata.put("document-status", "first");
            userMetadata.put("document-date", new SimpleDateFormat("yyyy-MM-dd").format(new Date()));

            String md5;
            try (FileInputStream md5In = new FileInputStream(file)) {
                md5 = buildMd5HashBase64String(md5In);
            }

            PutObjectResponse result = s3Client.putObject(PutObjectRequest.builder()
                .bucket(bucketName)
                .key(prefixWithBucket(objectKey))
                .contentType("text/plain;charset=UTF-8")
                .contentLength(file.length())
                //.contentEncoding("UTF-8")
                .contentMD5(md5)
                .metadata(userMetadata)
                .build(), RequestBody.fromFile(file));
            out.println("Created object \"" + objectKey + "\" with MD5 = \"" + md5 + "\" ETag = \"" + result.eTag());
        } catch (Exception e) {
            handleException(e);
        }
    }

    private void printObjectMetaData(HeadObjectResponse meta) {
        out.format("%-30s: %s%n", "contentType", meta.contentType());
        out.format("%-30s: %s%n", "contentLength", meta.contentLength());
        out.format("%-30s: %s%n", "contentEncoding", meta.contentEncoding());
        out.format("%-30s: %s%n", "contentDisposition", meta.contentDisposition());
        out.format("%-30s: %s%n", "cacheControl", meta.cacheControl());
        out.format("%-30s: %s%n", "eTag", meta.eTag());
        out.format("%-30s: %s%n", "lastModified", meta.lastModified());
        out.format("%-30s: %s%n", "expiration", meta.expiration());
        out.format("%-30s: %s%n", "expires", meta.expires());
        out.format("%-30s: %s%n", "partsCount", meta.partsCount());
        out.format("%-30s: %s%n", "restore", meta.restore());
        out.format("%-30s: %s%n", "versionId", meta.versionId());

        for (Map.Entry<String, String> entry : meta.metadata().entrySet()) {
            out.format("USER %-25s: %s%n", entry.getKey(), entry.getValue());
        }
    }

    private HeadObjectResponse headObject(String objectPath) {
        return s3Client.headObject(HeadObjectRequest.builder().bucket(bucketName).key(objectPath).build());
    }

    private void fetchContentAndMetaDataOfObject(String objectKey) {
        printTestCase("Downloading an object directly");
        try {
            String objectPath = prefixWithBucket(objectKey);
            out.println("Content of object \"" + objectPath + "\" is ...");

            try (ResponseInputStream<GetObjectResponse> in = s3Client.getObject(
                GetObjectRequest.builder().bucket(bucketName).key(objectPath).build())) {
                out.println(downloadTextContent(in, "UTF-8"));
                out.println();
            }

            out.println("Meta data of object is ...");
            printObjectMetaData(headObject(objectPath));
        } catch (Exception e) {
            handleException(e);
        }
    }

    void fetchContentAndMetaDataOfObjectWithPresignedUrl(String objectKey) {
        try {
            printTestCase("Downloading an object with presigned URL");

            String objectPath = prefixWithBucket(objectKey);

            GetObjectRequest getObjectRequest = GetObjectRequest.builder().bucket(bucketName).key(objectPath).build();
            String url = s3Presigner.presignGetObject(GetObjectPresignRequest.builder()
                .signatureDuration(Duration.ofMinutes(1))
                .getObjectRequest(getObjectRequest)
                .build()).url().toExternalForm();
            out.println("Pre-signed URL is \"" + url + "\"");

            out.println("Content of objects using pre-signed URL is ...");
            out.println(downloadTextContent(url, "UTF-8"));
            out.println();

            out.println("Meta data of object is ...");
            printObjectMetaData(headObject(objectPath));
        } catch (Exception e) {
            handleException(e);
        }
    }

    void createCopyOfExistingObject(String sourceKey, String destinationKey) {
        try {

            String sourceBucketName = bucketName;
            String destinationBucketName = bucketName;
            String sourcePath = prefixWithBucket(sourceBucketName, sourceKey);
            String destinationPath = prefixWithBucket(destinationBucketName, destinationKey);

            printTestCase("Make a copy of an existing object \"" + sourcePath + "\" with a new key \"" + destinationPath + "\"");

            // Meta data is copied by default (MetadataDirective.COPY)
            CopyObjectResponse result = s3Client.copyObject(CopyObjectRequest.builder()
                .sourceBucket(sourceBucketName)
                .sourceKey(sourcePath)
                .destinationBucket(destinationBucketName)
                .destinationKey(destinationPath)
                .build()); // minio: The specified key does not exist.
            out.println("Created copy object \"" + destinationPath + "\" with ETag = " + result.copyObjectResult().eTag());

            out.println("Showing the copied object's meta data");
            printObjectMetaData(headObject(destinationPath));
        } catch (Exception e) {
            handleException(e);
        }
    }

    String createNewVersionOfExistingObject(String objectKey) {
        try {
            printTestCase("Create a new version of an existing object - meta data only");

            String objectPath = prefixWithBucket(bucketName, objectKey);

            HeadObjectResponse existingMetaData = headObject(objectPath);

            byte[] content;
            try (ResponseInputStream<GetObjectResponse> in = s3Client.getObject(
                GetObjectRequest.builder().bucket(bucketName).key(objectPath).build())) {
                content = in.readAllBytes();
            }

            String checkMd5Base64 = Base64.encodeBase64String(MessageDigest.getInstance("MD5").digest(content));
            out.println("MD5 of content is (Base64) = " + checkMd5Base64);

            Map<String, String> userMetadata = new HashMap<>(existingMetaData.metadata());
            userMetadata.put("document-status", "second");

            PutObjectResponse result = s3Client.putObject(PutObjectRequest.builder()
                .bucket(bucketName)
                .key(objectPath)
                .metadata(userMetadata)
                .contentLength((long) content.length)
                .contentType(existingMetaData.contentType())
                .contentEncoding(existingMetaData.contentEncoding())
                .contentMD5(checkMd5Base64)
                .build(), RequestBody.fromBytes(content)); // not available in minio, unless checksum calculation is WHEN_REQUIRED
            out.println("Created with ETag = " + result.eTag());
            out.println("Showing an updated object's meta data");

            HeadObjectResponse updated = headObject(objectPath);
            out.format("%-30s: %s%n", "eTag", updated.eTag());
            out.format("%-30s: %s%n", "lastModified", updated.lastModified());
            out.format("%-30s: %s%n", "versionId", updated.versionId());
            for (Map.Entry<String, String> entry : updated.metadata().entrySet()) {
                out.format("USER %-25s: %s%n", entry.getKey(), entry.getValue());
            }
            return updated.versionId();
        } catch (Exception e) {
            handleException(e);
            return null;
        }
    }

    void listVersionsOfExistingObject(String prefix, boolean withMetaData) {
        try {
            printTestCase("List all version ids of an existing object (with meta data = " + withMetaData + ")");

            String keyMarker = null;
            String versionIdMarker = null;
            ListObjectVersionsResponse versionListing;
            do {
                versionListing = s3Client.listObjectVersions(ListObjectVersionsRequest.builder()
                    .bucket(bucketName)
                    .prefix(prefix)
                    .maxKeys(20)
                    .keyMarker(keyMarker)
                    .versionIdMarker(versionIdMarker)
                    .build());
                // MINIO: not available in minio, unless checksum calculation is WHEN_REQUIRED
                // AWS: There is no such thing as the ?versions sub-resource for a key
                for (ObjectVersion objectSummary : versionListing.versions()) {
                    out.print(" - " + objectSummary.key() + "  " + "size = " + objectSummary.size() + ", versionId = "
                        + objectSummary.versionId());
                    if (withMetaData) {
                        HeadObjectResponse meta = s3Client.headObject(HeadObjectRequest.builder()
                            .bucket(bucketName)
                            .key(objectSummary.key())
                            .versionId(objectSummary.versionId())
                            .build());
                        out.print(", document-status = " + meta.metadata().get("document-status"));
                    }
                    out.println();
                }
                keyMarker = versionListing.nextKeyMarker();
                versionIdMarker = versionListing.nextVersionIdMarker();
            } while (Boolean.TRUE.equals(versionListing.isTruncated()));
        } catch (Exception e) {
            handleException(e);
        }
    }

    private int listKeysWithPagingAndNextBatchOf(String prefix, int pageSize, int stopOnMax, boolean printOut) {

        printTestCase("ListKeysWithPagingAndNextBatchOf \"" + prefix + "\"...");
        int count = 0;

        try {
            ListObjectsResponse listing;
            String marker = null;

            int loop = 0;

            do {
                listing = s3Client.listObjects(ListObjectsRequest.builder()
                    .bucket(bucketName)
                    .prefix(prefix)
                    .maxKeys(pageSize)
                    .marker(marker)
                    .build());

                for (S3Object objectSummary : listing.contents()) {
                    if (printOut) {
                        out.println(" - " + loop + " " + count + " " + objectSummary.key() + "  " + "(size = " + objectSummary.size() + ")");
                    }
                    count++;
                }
                marker = nextMarker(listing);

                loop++;
            }
            while (Boolean.TRUE.equals(listing.isTruncated()) && count < stopOnMax);
        } catch (Exception e) {
            handleException(e);
        }

        return count;
    }

    private int listKeysWithPagingAndContinuationToken(String prefix, int pageSize, int stopOnMax, boolean printOut) {

        printTestCase("ListKeysWithPagingAndContinuationToken \"" + prefix + "\"...");

        int count = 0;

        try {
            ListObjectsV2Response listing;
            String continuationToken = null;

            int loop = 0;
            do {
                listing = s3Client.listObjectsV2(ListObjectsV2Request.builder()
                    .bucket(bucketName)
                    .prefix(prefix)
                    .maxKeys(pageSize)
                    .continuationToken(continuationToken)
                    .build());

                for (S3Object objectSummary : listing.contents()) {
                    if (printOut) {
                        out.println(" - " + listing.nextContinuationToken() + " " + loop + " "
                            + count + " " + objectSummary.key() + "  " + "(size = " + objectSummary.size() + ")");
                    }
                    count++;
                }

                continuationToken = listing.nextContinuationToken();

                loop++;
            }
            while (Boolean.TRUE.equals(listing.isTruncated()) && count < stopOnMax);

        } catch (Exception e) {
            handleException(e);
        }

        return count;
    }

    void listAndDeleteTestObjects(String prefix) {
        try {
            printTestCase("Delete the tests objects with prefix \"" + prefix + "\" ...");

            ListObjectsResponse objects = s3Client.listObjects(ListObjectsRequest.builder()
                .bucket(bucketName)
                .prefix(prefix)
                .maxKeys(20)
                .build());
            List<DeleteObjectRequest> deletes = new ArrayList<>();
            for (S3Object summary : objects.contents()) {
                deletes.add(DeleteObjectRequest.builder().bucket(bucketName).key(summary.key()).build());
            }
            for (DeleteObjectRequest deleteObjectRequest : deletes) {
                out.println("DEL " + deleteObjectRequest.bucket() + "/" + deleteObjectRequest.key());
                s3Client.deleteObject(deleteObjectRequest);
            }
        } catch (Exception e) {
            handleException(e);
        }
    }

    void deleteTestObjects(String prefix) {

        try {
            printTestCase("Delete the tests objects with prefix \"" + prefix + "\" ...");
            DeleteObjectsResponse delObjRes = s3Client.deleteObjects(DeleteObjectsRequest.builder()
                .bucket(bucketName)
                .delete(Delete.builder()
                    .objects(ObjectIdentifier.builder().key(prefix).build())
                    .quiet(false)
                    .build())
                .build());

            // Verify that the objects were deleted successfully.
            out.println(delObjRes.deleted().size() + " objects successfully deleted.");
        } catch (Exception e) {
            handleException(e);
        }
    }

    // ----------------------------------------------------------------------------------------

    private String prefixWithBucket(String path) {
        return prefixWithBucket(bucketName, path);
    }

    private String prefixWithBucket(String bucketName, String path) {
        if (s3ClientConfigurationProperties.isPrefixWithBucketName()) {
            return bucketName + "/" + path;
        } else {
            return path;
        }
    }

    // ----------------------------------------------------------------------------------------

    private static File createSampleFile() throws IOException {
        File file = File.createTempFile("smoke-test-", ".txt");
        file.deleteOnExit();
        try (Writer writer = new OutputStreamWriter(new FileOutputStream(file))) {
            writer.write("abcdefghijklmnopqrstuvwxyz\n");
            writer.write("01234567890112345678901234\n");
            writer.write("!@#$%^&*()-=[]{};':',.<>/?\n");
            writer.write("ABCDEFGHIJKLMNOPQRSTUVWXYZ\n");
            writer.write("äöüÄÖÜß€~²³\n");
        }
        return file;
    }

    private static void printTestCase(String name) {
        out.println();
        out.println("------------- " + name + " ------------------------");
    }

    private static byte[] buildMd5Hash(InputStream in) throws IOException, NoSuchAlgorithmException {
        try (in) {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] buf = new byte[4096];
            int bytesRead;
            while ((bytesRead = in.read(buf)) > 0) {
                md.update(buf, 0, bytesRead);
            }
            return md.digest();
        }
    }

    private static String buildMd5HashBase64String(InputStream in) throws NoSuchAlgorithmException, IOException {
        return Base64.encodeBase64String(buildMd5Hash(in));
    }

    @SuppressWarnings("SameParameterValue")
    private String downloadTextContent(String url, String charSetName) throws Exception {
        try (CloseableHttpClient httpClient = HttpClientBuilder.create().build();
        ) {
            final HttpGet httpGet = new HttpGet(url);
            try (CloseableHttpResponse closeableHttpResponse = httpClient.execute(httpGet)) {
                return EntityUtils.toString(closeableHttpResponse.getEntity(), charSetName);
            }
        }
    }

    @SuppressWarnings("SameParameterValue")
    private String downloadTextContent(InputStream in, String charSetName) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        pipeBlobStream(in, out, 4096);
        return out.toString(Charset.forName(charSetName));
    }

    @SuppressWarnings("SameParameterValue")
    private static void pipeBlobStream(InputStream in, OutputStream out, int bufferSize) throws IOException {
        byte[] buf = new byte[bufferSize];
        int bytesRead;
        while ((bytesRead = in.read(buf)) > 0) {
            out.write(buf, 0, bytesRead);
        }
    }

    private static void handleException(Exception e) {
        if (e instanceof SdkServiceException sse) {
            out.println("Caught an SdkServiceException, which means your request made it "
                + "to Amazon S3, but was rejected with an error response for some reason.");
            out.println("Error Message:    " + sse.getMessage());
            out.println("HTTP Status Code: " + sse.statusCode());
            out.println("Request ID:       " + sse.requestId());
            sse.printStackTrace();
        } else if (e instanceof SdkException se) {
            out.println("Caught an SdkException, which means the client encountered "
                + "a serious internal problem while trying to communicate with S3, "
                + "such as not being able to access the network.");
            out.println("Error Message:    " + se.getMessage());
            out.println("Retryable:        " + se.retryable());
            se.printStackTrace();
        } else {
            e.printStackTrace();
        }
    }
}