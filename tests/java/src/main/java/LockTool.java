import com.amazonaws.services.dynamodbv2.AcquireLockOptions;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClient;
import com.amazonaws.services.dynamodbv2.AmazonDynamoDBLockClientOptions;
import com.amazonaws.services.dynamodbv2.LockItem;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

/**
 * Reads one command per line on stdin and answers with one JSON line on stdout:
 *   acquire KEY WAIT_MS [DATA]   -> {"ok":true,"rvn":"..."} or {"ok":false,"error":"..."}
 *   release KEY                  -> {"ok":true|false}
 *   get KEY                      -> {"present":bool,"owner":"...","released":bool,"data":"base64"}
 *   quit
 * Arguments: ENDPOINT TABLE OWNER LEASE_MS HEARTBEAT_MS
 */
public class LockTool {
    public static void main(String[] args) throws Exception {
        DynamoDbClient ddb = DynamoDbClient.builder()
            .endpointOverride(URI.create(args[0]))
            .region(Region.US_EAST_1)
            .httpClient(UrlConnectionHttpClient.create())
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("testing", "testing")))
            .build();
        AmazonDynamoDBLockClient client = new AmazonDynamoDBLockClient(
            AmazonDynamoDBLockClientOptions.builder(ddb, args[1])
                .withOwnerName(args[2])
                .withLeaseDuration(Long.parseLong(args[3]))
                .withHeartbeatPeriod(Long.parseLong(args[4]))
                .withTimeUnit(TimeUnit.MILLISECONDS)
                .withCreateHeartbeatBackgroundThread(true)
                .build());
        Map<String, LockItem> held = new HashMap<>();
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = in.readLine()) != null) {
            String[] p = line.trim().split(" ");
            String out;
            try {
                switch (p[0]) {
                    case "acquire": {
                        AcquireLockOptions.AcquireLockOptionsBuilder b = AcquireLockOptions.builder(p[1])
                            .withAdditionalTimeToWaitForLock(Long.parseLong(p[2]))
                            .withRefreshPeriod(100L)
                            .withTimeUnit(TimeUnit.MILLISECONDS);
                        if (p.length > 3) {
                            b.withData(ByteBuffer.wrap(p[3].getBytes(StandardCharsets.UTF_8)));
                        }
                        Optional<LockItem> lock = client.tryAcquireLock(b.build());
                        if (lock.isPresent()) {
                            held.put(p[1], lock.get());
                            out = "{\"ok\":true,\"rvn\":\"" + lock.get().getRecordVersionNumber() + "\"}";
                        } else {
                            out = "{\"ok\":false}";
                        }
                        break;
                    }
                    case "release": {
                        LockItem lock = held.remove(p[1]);
                        out = "{\"ok\":" + (lock != null && client.releaseLock(lock)) + "}";
                        break;
                    }
                    case "get": {
                        Optional<LockItem> lock = client.getLock(p[1], Optional.empty());
                        if (lock.isPresent()) {
                            String data = lock.get().getData()
                                .map(bb -> { byte[] a = new byte[bb.remaining()]; bb.duplicate().get(a); return Base64.getEncoder().encodeToString(a); })
                                .orElse("");
                            out = "{\"present\":true,\"owner\":\"" + lock.get().getOwnerName() + "\",\"data\":\"" + data + "\"}";
                        } else {
                            out = "{\"present\":false}";
                        }
                        break;
                    }
                    case "quit":
                        client.close();
                        System.out.println("{\"ok\":true}");
                        return;
                    default:
                        out = "{\"error\":\"unknown command\"}";
                }
            } catch (Exception e) {
                out = "{\"error\":\"" + e.getClass().getSimpleName() + "\"}";
            }
            System.out.println(out);
            System.out.flush();
        }
    }
}
