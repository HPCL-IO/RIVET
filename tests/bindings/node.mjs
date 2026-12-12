import assert from "node:assert/strict";
import { Client, ServerError } from "../../bindings/node/rivet.mjs";

const c = await Client.connect(Number(process.env.RIVET_NATIVE_TEST_PORT));
try {
    await c.call("AUTH", process.env.RIVET_NATIVE_TEST_PASSWORD);
    const key = Buffer.from([0, 255]);
    const {cursor, values} = await c.snapshot();
    assert([...values].some(([k, v]) => k.equals(key) && v.equals(key)));
    assert.deepEqual(await c.call(2, key), key);
    assert.equal(await c.call(3, "interop.node", key), "OK");
    const batch = await c.changes(cursor);
    assert.deepEqual(batch.rows, [[cursor.revision + 1n, Buffer.from("interop.node"), key]]);
    assert.deepEqual(await c.cursor(), batch.cursor);
    await c.call(3, "overwrite", "1");
    await c.call(4, "overwrite");
    await assert.rejects(c.changes(cursor), e => e instanceof ServerError && e.lagged);
    assert.equal((await c.changes(batch.cursor)).rows[1][2], null);
} finally {
    c.close();
}
