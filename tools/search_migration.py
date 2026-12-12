"""Transfer Redis Search schema definitions through the command API."""

import redis


def names(db, required=False):
    selected = int(db.connection_pool.connection_kwargs.get("db", 0))
    if selected and "rivet_version" not in db.info(section="server"):
        if required:
            raise ValueError(
                "Redis Search indexes require database zero on the destination"
            )
        return set()
    try:
        return set(db.execute_command("FT._LIST"))
    except redis.ResponseError as error:
        if not required and "unknown command" in str(error).lower():
            return set()
        raise


def pairs(value):
    if isinstance(value, dict):
        return value
    return dict(zip(value[::2], value[1::2], strict=True))


def definition(db, name):
    metadata = pairs(db.execute_command("FT.INFO", name))
    rule = pairs(metadata[b"index_definition"])
    if (
        metadata[b"index_options"]
        or set(rule) - {b"key_type", b"prefixes", b"default_score", b"indexes_all"}
        or float(rule[b"default_score"]) != 1
        or rule.get(b"indexes_all", b"false") != b"false"
    ):
        raise ValueError(f"unsupported search index options on {name!r}")
    prefixes = rule[b"prefixes"]
    args = [b"ON", rule[b"key_type"], b"PREFIX", len(prefixes), *sorted(prefixes)]
    if b"stopwords_list" in metadata:
        stops = sorted(metadata[b"stopwords_list"])
        args.extend([b"STOPWORDS", len(stops), *stops])
    args.append(b"SCHEMA")
    for attribute in metadata[b"attributes"]:
        if isinstance(attribute, dict):
            data = dict(attribute)
            flags = set(data.pop(b"flags", []))
        else:
            data = {}
            flags = set()
            it = iter(attribute)
            for word in it:
                if word in (
                    b"identifier",
                    b"attribute",
                    b"type",
                    b"WEIGHT",
                    b"SEPARATOR",
                    b"algorithm",
                    b"data_type",
                    b"dim",
                    b"distance_metric",
                ):
                    data[word] = next(it)
                else:
                    flags.add(word)
        if flags - {b"NOSTEM", b"SORTABLE", b"UNF", b"CASESENSITIVE", b"NOINDEX"}:
            raise ValueError(f"unsupported search field flags on {name!r}")
        args.append(data[b"identifier"])
        if data[b"attribute"] != data[b"identifier"]:
            args.extend([b"AS", data[b"attribute"]])
        kind = data[b"type"]
        args.append(kind)
        if kind == b"TEXT":
            if b"NOSTEM" in flags:
                args.append(b"NOSTEM")
            args.extend([b"WEIGHT", float(data[b"WEIGHT"])])
        elif kind == b"TAG":
            if data[b"SEPARATOR"]:
                args.extend([b"SEPARATOR", data[b"SEPARATOR"]])
            if b"CASESENSITIVE" in flags:
                args.append(b"CASESENSITIVE")
        elif kind == b"VECTOR" and data[b"algorithm"] == b"FLAT":
            args.extend(
                [
                    b"FLAT",
                    6,
                    b"TYPE",
                    data[b"data_type"],
                    b"DIM",
                    int(data[b"dim"]),
                    b"DISTANCE_METRIC",
                    data[b"distance_metric"],
                ]
            )
        elif kind != b"NUMERIC":
            raise ValueError(f"unsupported search field type on {name!r}")
        if b"SORTABLE" in flags:
            args.append(b"SORTABLE")
            if b"UNF" in flags and rule[b"key_type"] == b"HASH" and kind == b"TEXT":
                args.append(b"UNF")
        if b"NOINDEX" in flags:
            args.append(b"NOINDEX")
    return args


def plan(source, target):
    incoming = names(source)
    existing = names(target, required=bool(incoming))
    if existing - incoming:
        raise ValueError("destination has additional search indexes")
    create = {}
    for name in sorted(incoming):
        spec = definition(source, name)
        if name in existing:
            if definition(target, name) != spec:
                raise ValueError(f"search schema mismatch on {name!r}")
        else:
            create[name] = spec
    return create


def apply(target, create):
    for name, args in create.items():
        target.execute_command("FT.CREATE", name, *args)
        if definition(target, name) != args:
            raise ValueError(f"search schema verification failed for {name!r}")
