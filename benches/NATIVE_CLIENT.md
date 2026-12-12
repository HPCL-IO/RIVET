# Rust NativeClient pipeline decoding

The baseline was RC3 (`deee0a3e`). The candidate (`4ee56ae1`) reads already-buffered scalar payloads into the final reply value, uses the original allocation for valid fragmented text, and reserves bounded space for pipeline and container outputs. Large replies read the rest of their declared payload into independently owned storage. The connection's read buffer stays at 32 KiB. Fragmented array, map, set and push replies, binary values, invalid UTF-8 replacement, EOF, item and nesting limits were exercised across buffer boundaries.

Both Windows MSVC release test executables ran the same checked in-memory stream through the public `NativeClient::pipeline` API. Each batch contained 64 commands. Status replies varied over two ASCII bytes, while bulk replies contained deterministic changing binary data. Checks covered every byte after each timed batch. The timed interval covers command encoding, in-memory writes, decoding and allocation. Readback verification and final destruction of the returned vector occur outside the interval.

Sixteen single-threaded processes ran on logical CPU 14 of an Intel Core i9-10900KF with below-normal priority. Four blocks alternated ABBA and BAAB order. Across all cases 2,232,320 returned values and 406,847,488 bytes were checked. The table shows median thread cycles per reply, the median elapsed nanoseconds per reply and the number of pairs with fewer candidate cycles. Process scheduling contributed substantial wall-time variability, particularly at 64 KiB. These measurements are local decode costs. [All sample counts, timings, cycles and binary digests](results/native-client-windows.json)

| Reply | Baseline cycles | Candidate cycles | Baseline ns | Candidate ns | Paired cycle wins |
|---|---:|---:|---:|---:|---:|
| Two-byte status | 963 | 506 | 596 | 415 | 8/8 |
| 1 KiB bulk | 3,136 | 1,854 | 1,892 | 836 | 8/8 |
| 64 KiB bulk | 212,604 | 195,110 | 207,111 | 168,914 | 6/8 |

A separate mTLS connection to a running RIVET server verified all 512 changing 1 KiB and 64 KiB values across eight write/read pipeline pairs. The repository TLS rotation fixture also passed with the candidate CLI. Twelve library tests passed on Windows MSVC release and Linux debug builds. Clippy passed for the client library and test targets. An earlier large-response experiment using `Read::take().read_to_end()` produced a lower 64 KiB rate than RC3 in the first matched trial. The measured candidate reads the exact remaining payload.

~~~sh
cargo test --release --locked --features client --lib client::tests::
cargo test --release --locked --features client --lib \
  client::tests::checked_pipeline_measurement -- --exact --ignored --nocapture --test-threads=1
~~~

To repeat the baseline control, use the candidate's `src/client/tests.rs` on the baseline checkout with its `#[cfg(test)] mod tests;` declaration in `src/client.rs`. Keep the compiler and feature flags identical for both builds. The harness prints checked counts and elapsed nanoseconds on every platform, and thread cycles on Windows.
