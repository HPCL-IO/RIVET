import net from "node:net";
import { once } from "node:events";
import { Readable } from "node:stream";

export class ServerError extends Error {
    get lagged() { return this.message.startsWith("LAGGED "); }
}

export class Client {
    #socket;
    #reader;
    #chunk = Buffer.alloc(0);
    #calls = Promise.resolve();

    constructor(socket) {
        this.#socket = socket;
        this.#reader = Readable.toWeb(socket).getReader();
    }

    static async open(socket) {
        const client = new Client(socket);
        try {
            await client.#write(Buffer.from([82, 86, 84, 1]));
            return client;
        } catch (err) {
            client.close();
            throw err;
        }
    }

    static async connect(port = 6380, host = "127.0.0.1") {
        const socket = net.createConnection({port, host});
        await once(socket, "connect");
        return Client.open(socket);
    }

    close() { this.#socket.destroy(); }

    #write(bytes) {
        return new Promise((resolve, reject) => {
            this.#socket.write(bytes, err => err ? reject(err) : resolve());
        });
    }

    async #read(n) {
        const out = Buffer.allocUnsafe(n);
        let written = 0;
        while (written < n) {
            if (this.#chunk.length === 0) {
                const {done, value} = await this.#reader.read();
                if (done) throw new Error("incomplete reply");
                this.#chunk = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
            }
            const take = Math.min(n - written, this.#chunk.length);
            this.#chunk.copy(out, written, 0, take);
            this.#chunk = this.#chunk.subarray(take);
            written += take;
        }
        return out;
    }

    async #decode(depth, budget) {
        const read = n => {
            budget.left -= n;
            if (budget.left < 0) throw new Error("reply too large");
            return this.#read(n);
        };
        if (depth > 32) throw new Error("reply too deep");
        const tag = (await read(1))[0];
        if (tag === 0) return null;
        if (tag === 3) return (await read(8)).readBigInt64BE();
        if (tag > 8) throw new Error("invalid reply tag");
        const n = (await read(4)).readUInt32BE();
        if (tag === 1 || tag === 2 || tag === 4) {
            const data = await read(n);
            if (tag === 4) return data;
            return tag === 2 ? new ServerError(data.toString()) : data.toString();
        }
        if (n > Math.min(1 << 20, budget.left)) throw new Error("too many reply items");
        if (tag === 6) {
            const map = new Map();
            for (let i = 0; i < n; i++) {
                map.set(await this.#decode(depth + 1, budget), await this.#decode(depth + 1, budget));
            }
            return map;
        }
        const items = [];
        for (let i = 0; i < n; i++) items.push(await this.#decode(depth + 1, budget));
        return tag === 7 ? new Set(items) : items;
    }

    async call(op, ...args) {
        if (typeof op === "string") {
            args.unshift(op);
            op = 0;
        }
        if (!Number.isInteger(op) || op < 0 || op > 255 || (op === 0 && !args.length) || args.length > 4096 + Number(op === 0))
            throw new RangeError("invalid opcode or argument count");
        const header = Buffer.alloc(3);
        header[0] = op;
        header.writeUInt16BE(args.length, 1);
        const parts = [header];
        let size = header.length;
        for (const arg of args) {
            if (typeof arg !== "string" && !(arg instanceof Uint8Array))
                throw new TypeError("arguments must be strings or bytes");
            const data = Buffer.from(arg);
            size += data.length + 4;
            if (size > 16 << 20) throw new RangeError("frame too large");
            const length = Buffer.alloc(4);
            length.writeUInt32BE(data.length);
            parts.push(length, data);
        }
        const frame = Buffer.concat(parts, size);
        const result = this.#calls.then(async () => {
            let reply;
            try {
                await this.#write(frame);
                reply = await this.#decode(0, {left: 64 << 20});
            } catch (err) {
                this.close();
                throw err;
            }
            if (reply instanceof ServerError) throw reply;
            return reply;
        });
        this.#calls = result.catch(() => {});
        return result;
    }

    async cursor() {
        const [epoch, revision] = await this.call(65);
        return {epoch, revision};
    }

    async snapshot() {
        const [epoch, revision, values] = await this.call(82);
        return {cursor: {epoch, revision}, values};
    }

    async changes(cursor, limit = 256) {
        for (let i = 0; i < 33; i++) {
            try {
                const rows = await this.call(66, cursor.epoch, String(cursor.revision), String(limit));
                return {cursor: {epoch: cursor.epoch, revision: rows.at(-1)?.[0] ?? cursor.revision}, rows};
            } catch (error) {
                const parts = error.message.split(" ");
                if (!(error instanceof ServerError) || parts.length !== 3 ||
                    parts[0] !== "HISTORY" || parts[2] !== String(cursor.revision)) throw error;
                cursor = {epoch: Buffer.from(parts[1], "ascii"), revision: cursor.revision};
            }
        }
        throw new ServerError("LAGGED too many database promotions");
    }
}
