# Native access control

RVT/2 authorizes a whole batch before the kernel checks revisions, reads values, or applies the first mutation. Every item has a database, a binary key and a typed operation. Failure returns the index of the first denied item. A denied principal or database returns a global failure. Both cases omit the epoch from the response.

## Explicit native grants

Set `RIVET_NATIVE_ACCESS_FILE` to the path of a policy on either server. The file grants permissions to authenticated account names. The full server uses its existing passwords, account enablement and tenant authentication. An account can have different permissions on the RESP and RVT/2 listeners. The standalone server uses the `default` account with its configured `RIVET_PASSWORD` or `RIVET_PASSWORD_FILE`. Existing loopback configurations that allow the default account without a password continue to use that identity.

For a full server with a single password and no Redis ACL file, use `default` in the native policy. A tenant manifest can set its own `native_access_file`, resolved relative to the manifest. Write the tenant-local username in this file. A client authenticates as `tenant/user` to enter the tenant. An omitted tenant policy uses that tenant's compatibility grants. Each endpoint loads its own policy.

```text
rivet-access 1
grant default 0 read,write prefix:catalog:
grant default 0 add key:visits
grant analyst 1-3,8 select *
grant analyst 1-3,8 dot prefix:embedding:
grant analyst 8 read key-hex:00ff
```

The first nonempty, noncomment line must be `rivet-access 1`. Each subsequent line contains five whitespace-separated fields, `grant USER DATABASES ACTIONS SCOPE`. A line beginning with `#` after trimming is a comment. Save the file as UTF-8. The maximum size is 1 MiB, with up to 256 grants per user and 128 ranges per database list.

- **USER** is a case-sensitive account name of 1 to 512 printable nonwhitespace ASCII bytes. The slash is reserved for tenant routing.
- **DATABASES** is `*` or a comma-separated list of unsigned 16-bit database numbers and inclusive ranges. For example, `0,2-5` covers five databases. The server's database limits still apply.
- **ACTIONS** lists one or more comma-separated names from the table below.
- **SCOPE** is `*`, `key:TEXT`, `prefix:TEXT`, `key-hex:HEX` or `prefix-hex:HEX`. Text is the literal UTF-8 byte sequence. Hex encodes two digits per byte and can represent whitespace, NUL or arbitrary binary data. Exact scopes allow the empty key. Prefix scopes require at least one byte. These comparisons are case-sensitive. A `select` grant requires scope `*`.

| Action | Permitted operation |
| --- | --- |
| `read` | GET and revision checks for matching keys |
| `write` | PUT |
| `delete` | DELETE |
| `add` | ADD, including its numeric result |
| `dot` | DOT, including its numeric result |
| `select` | Select a different database, including for an empty batch |

Grants are additive. For each required action, one grant must match the action, the database and the key together. A guarded operation requires both its own action and `read` on that key. For example, an account with only `write` can overwrite a key but cannot test a revision or distinguish an incorrect guard from a correct one. The batch fails authorization in either case.

Sessions begin in database 0. The database restriction on grants is checked on every request, including requests to the current database. An empty batch can return the epoch only in a database for which the principal has a grant. Switching databases also requires `select` on the destination. Changing account on the full server resets the selected database to 0.

The full server checks account enablement before consulting native grants. An absent or disabled account cannot acquire permissions from the policy. An enabled account with no native grant receives Denied even when its compatibility permissions cover every command.

## Reloads

An invalid or missing policy prevents startup. After startup, one watcher per configured file reads it every 250 ms. A valid replacement becomes visible to existing connections as one policy. If a read or parse fails, the watcher publishes a deny-all policy and logs the file error. A subsequent valid replacement restores service.

A batch uses the policy in effect at authorization. A queued standalone batch is authorized when its worker receives it. Publish policy changes with a temporary file and an atomic rename so that the watcher sees complete versions. A connection can use the previous policy until the watcher observes the change. Removing the file at runtime revokes access when detected. Start the service with the configuration option unset to return to its default authorization model.

## Existing deployments

With the option unset, the full server projects Redis ACL command and category rules into native capabilities when it creates or updates each selector. The native execution path checks these capabilities directly. Existing ACL key globs and read/write flags retain their meaning and remain attached to their original selector. Changes made by `ACL SETUSER` and `ACL LOAD` apply to the next batch on an existing connection. The standalone server retains its existing default-account access when no policy is configured.

| Existing command permission | Native actions | Required ACL key access |
| --- | --- | --- |
| GET | `read`, `dot` | Read |
| SET | `write` | Write |
| DEL | `delete` | Write |
| INCRBY | `add` | Read and write in the same selector |
| SELECT | `select` | None |

A selector granting a command exclusively on one pattern cannot borrow another selector's key pattern. A revision guard is a separate read permission check, so its permission may come from any valid read selector for the same key. A failed authorization on the full server is recorded in `ACL LOG` with the `rvt2` context and the action being authorized.
