import io.hpcl.rivet.Client;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class BindingsTest {
    public static void main(String[] args) throws Exception {
        try (Client client = Client.connect("127.0.0.1", Integer.parseInt(System.getenv("RIVET_NATIVE_TEST_PORT")), 5000)) {
            client.call("AUTH", System.getenv("RIVET_NATIVE_TEST_PASSWORD").getBytes(StandardCharsets.UTF_8));
            byte[] key = {0, (byte) 255};
            byte[] name = "interop.java".getBytes(StandardCharsets.US_ASCII);
            var initial = client.snapshot();
            assert initial.values().entries().stream().anyMatch(p ->
                Arrays.equals((byte[]) p.key(), key) && Arrays.equals((byte[]) p.value(), key));
            assert Arrays.equals((byte[]) client.call(2, key), key);
            assert client.call(3, name, key).equals("OK");
            var batch = client.changes(initial.cursor(), 10);
            assert batch.rows().size() == 1 && batch.cursor().revision() == client.cursor().revision();
            var row = batch.rows().get(0);
            assert Arrays.equals(row.key(), name) && Arrays.equals((byte[]) row.value(), key);
            client.call(3, new byte[]{5}, key);
            client.call(4, new byte[]{5});
            assert client.changes(batch.cursor(), 2).rows().get(1).value() == null;
            try {
                client.changes(initial.cursor(), 10);
                throw new AssertionError("expected ring gap");
            } catch (Client.ServerError error) {
                assert error.lagged();
            }
        }
    }
}
