use crate::{
    command,
    database::Database,
    error::{Error, Result, invalid},
    reply::{Command, Properties, Reply, float_repr, reply_repr},
};
use bytes::Bytes;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq)]
pub enum Token {
    Value(Reply),
    Float(f64),
}

pub type Definition = Vec<Token>;
pub type Plan = Vec<(Reply, Definition)>;

const RULE_KEYS: [&[u8]; 4] = [b"key_type", b"prefixes", b"default_score", b"indexes_all"];
const VALUED_WORDS: [&[u8]; 9] = [
    b"identifier",
    b"attribute",
    b"type",
    b"WEIGHT",
    b"SEPARATOR",
    b"algorithm",
    b"data_type",
    b"dim",
    b"distance_metric",
];
const FIELD_FLAGS: [&[u8]; 5] = [b"NOSTEM", b"SORTABLE", b"UNF", b"CASESENSITIVE", b"NOINDEX"];

fn word(text: &'static [u8]) -> Token {
    Token::Value(Reply::Data(Bytes::from_static(text)))
}

fn count(number: usize) -> Token {
    Token::Value(Reply::Int(number as i64))
}

impl Token {
    fn to_argument(&self) -> Result<Vec<u8>> {
        match self {
            Self::Value(reply) => reply.to_argument(),
            Self::Float(value) => Ok(float_repr(*value).into_bytes()),
        }
    }
}

async fn has_rivet_version(database: &mut Database) -> Result<bool> {
    let reply = database.call(command!["INFO", "server"]).await?;
    let text = reply.expect_data("INFO")?;
    Ok(String::from_utf8_lossy(text).lines().any(|line| {
        !line.starts_with('#')
            && line
                .split_once(':')
                .is_some_and(|(name, _)| name == "rivet_version")
    }))
}

async fn names(database: &mut Database, required: bool) -> Result<BTreeSet<Reply>> {
    if database.index() != 0 && !has_rivet_version(database).await? {
        if required {
            return Err(invalid(
                "Redis Search indexes require database zero on the destination",
            ));
        }
        return Ok(BTreeSet::new());
    }
    match database.call(command!["FT._LIST"]).await {
        Ok(reply) => Ok(reply.expect_list("FT._LIST")?.iter().cloned().collect()),
        Err(Error::Server(message))
            if !required && message.to_lowercase().contains("unknown command") =>
        {
            Ok(BTreeSet::new())
        }
        Err(error) => Err(error),
    }
}

fn unsupported(what: &str, name: &Reply) -> Error {
    invalid(format!("unsupported search {what} on {}", reply_repr(name)))
}

struct Attribute {
    values: Vec<(Reply, Reply)>,
    flags: BTreeSet<Reply>,
}

impl Attribute {
    fn parse(attribute: &Reply) -> Result<Self> {
        let mut values: Vec<(Reply, Reply)> = Vec::new();
        let mut flags = BTreeSet::new();
        let mut words = attribute.expect_list("FT.INFO attribute")?.iter();
        while let Some(item) = words.next() {
            if VALUED_WORDS.iter().any(|name| item.is_data(name)) {
                let value = words
                    .next()
                    .ok_or_else(|| invalid("FT.INFO attribute is missing a value"))?
                    .clone();
                match values.iter_mut().find(|(known, _)| known == item) {
                    Some(entry) => entry.1 = value,
                    None => values.push((item.clone(), value)),
                }
            } else {
                flags.insert(item.clone());
            }
        }
        Ok(Self { values, flags })
    }

    fn get(&self, name: &[u8]) -> Result<&Reply> {
        self.values
            .iter()
            .find(|(known, _)| known.is_data(name))
            .map(|(_, value)| value)
            .ok_or_else(|| invalid(format!("missing field {}", crate::reply::bytes_repr(name))))
    }

    fn has(&self, flag: &[u8]) -> bool {
        self.flags.iter().any(|known| known.is_data(flag))
    }
}

pub async fn definition(database: &mut Database, name: &Reply) -> Result<Definition> {
    let mut frame = command!["FT.INFO"];
    frame.push(name.to_argument()?);
    let metadata = Properties::from_reply(&database.call(frame).await?, "FT.INFO")?;
    build_definition(&metadata, name)
}

fn build_definition(metadata: &Properties, name: &Reply) -> Result<Definition> {
    let rule = Properties::from_reply(metadata.require(b"index_definition")?, "index_definition")?;
    if metadata.require(b"index_options")?.is_truthy()
        || rule
            .keys()
            .any(|key| !RULE_KEYS.iter().any(|allowed| key.is_data(allowed)))
        || rule.require(b"default_score")?.to_float("default_score")? != 1.0
        || rule
            .get(b"indexes_all")
            .is_some_and(|value| !value.is_data(b"false"))
    {
        return Err(unsupported("index options", name));
    }
    let key_type = rule.require(b"key_type")?;
    let mut prefixes = rule.require(b"prefixes")?.expect_list("prefixes")?.to_vec();
    prefixes.sort();
    let mut args = vec![
        word(b"ON"),
        Token::Value(key_type.clone()),
        word(b"PREFIX"),
        count(prefixes.len()),
    ];
    args.extend(prefixes.into_iter().map(Token::Value));
    if let Some(stopwords) = metadata.get(b"stopwords_list") {
        let mut stops = stopwords.expect_list("stopwords_list")?.to_vec();
        stops.sort();
        args.push(word(b"STOPWORDS"));
        args.push(count(stops.len()));
        args.extend(stops.into_iter().map(Token::Value));
    }
    args.push(word(b"SCHEMA"));
    for attribute in metadata.require(b"attributes")?.expect_list("attributes")? {
        let attribute = Attribute::parse(attribute)?;
        if attribute
            .flags
            .iter()
            .any(|flag| !FIELD_FLAGS.iter().any(|allowed| flag.is_data(allowed)))
        {
            return Err(unsupported("field flags", name));
        }
        let identifier = attribute.get(b"identifier")?;
        args.push(Token::Value(identifier.clone()));
        let alias = attribute.get(b"attribute")?;
        if alias != identifier {
            args.push(word(b"AS"));
            args.push(Token::Value(alias.clone()));
        }
        let kind = attribute.get(b"type")?;
        args.push(Token::Value(kind.clone()));
        if kind.is_data(b"TEXT") {
            if attribute.has(b"NOSTEM") {
                args.push(word(b"NOSTEM"));
            }
            args.push(word(b"WEIGHT"));
            args.push(Token::Float(attribute.get(b"WEIGHT")?.to_float("WEIGHT")?));
        } else if kind.is_data(b"TAG") {
            let separator = attribute.get(b"SEPARATOR")?;
            if separator.is_truthy() {
                args.push(word(b"SEPARATOR"));
                args.push(Token::Value(separator.clone()));
            }
            if attribute.has(b"CASESENSITIVE") {
                args.push(word(b"CASESENSITIVE"));
            }
        } else if kind.is_data(b"VECTOR") && attribute.get(b"algorithm")?.is_data(b"FLAT") {
            args.extend([
                word(b"FLAT"),
                count(6),
                word(b"TYPE"),
                Token::Value(attribute.get(b"data_type")?.clone()),
                word(b"DIM"),
                Token::Value(Reply::Int(attribute.get(b"dim")?.to_integer("dim")?)),
                word(b"DISTANCE_METRIC"),
                Token::Value(attribute.get(b"distance_metric")?.clone()),
            ]);
        } else if !kind.is_data(b"NUMERIC") {
            return Err(unsupported("field type", name));
        }
        if attribute.has(b"SORTABLE") {
            args.push(word(b"SORTABLE"));
            if attribute.has(b"UNF") && key_type.is_data(b"HASH") && kind.is_data(b"TEXT") {
                args.push(word(b"UNF"));
            }
        }
        if attribute.has(b"NOINDEX") {
            args.push(word(b"NOINDEX"));
        }
    }
    Ok(args)
}

pub async fn plan(source: &mut Database, target: &mut Database) -> Result<Plan> {
    let incoming = names(source, false).await?;
    let existing = names(target, !incoming.is_empty()).await?;
    if existing.iter().any(|name| !incoming.contains(name)) {
        return Err(invalid("destination has additional search indexes"));
    }
    let mut create = Vec::new();
    for name in incoming {
        let spec = definition(source, &name).await?;
        if existing.contains(&name) {
            if definition(target, &name).await? != spec {
                return Err(invalid(format!(
                    "search schema mismatch on {}",
                    reply_repr(&name)
                )));
            }
        } else {
            create.push((name, spec));
        }
    }
    Ok(create)
}

pub async fn apply(target: &mut Database, create: &Plan) -> Result<()> {
    for (name, args) in create {
        let mut frame: Command = command!["FT.CREATE"];
        frame.push(name.to_argument()?);
        for token in args {
            frame.push(token.to_argument()?);
        }
        target.call(frame).await?;
        if definition(target, name).await? != *args {
            return Err(invalid(format!(
                "search schema verification failed for {}",
                reply_repr(name)
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(text: &str) -> Reply {
        Reply::Data(Bytes::copy_from_slice(text.as_bytes()))
    }

    fn list(items: &[&str]) -> Reply {
        Reply::List(items.iter().map(|item| data(item)).collect())
    }

    fn metadata(options: Reply, rule: Reply, attributes: Vec<Reply>) -> Properties {
        Properties::from_list(&[
            data("index_name"),
            data("items"),
            data("index_options"),
            options,
            data("index_definition"),
            rule,
            data("attributes"),
            Reply::List(attributes),
        ])
        .unwrap()
    }

    fn hash_rule() -> Reply {
        Reply::List(vec![
            data("key_type"),
            data("HASH"),
            data("prefixes"),
            list(&["item:"]),
            data("default_score"),
            data("1"),
            data("indexes_all"),
            data("false"),
        ])
    }

    fn rendered(definition: &Definition) -> Vec<String> {
        definition
            .iter()
            .map(|token| String::from_utf8(token.to_argument().unwrap()).unwrap())
            .collect()
    }

    #[test]
    fn rebuilds_create_arguments_from_info() {
        let attributes = vec![
            list(&[
                "identifier",
                "name",
                "attribute",
                "name",
                "type",
                "TEXT",
                "WEIGHT",
                "2",
                "NOSTEM",
                "SORTABLE",
                "UNF",
            ]),
            list(&[
                "identifier",
                "price",
                "attribute",
                "price",
                "type",
                "NUMERIC",
                "SORTABLE",
            ]),
            list(&[
                "identifier",
                "tag",
                "attribute",
                "tag",
                "type",
                "TAG",
                "SEPARATOR",
                ";",
                "CASESENSITIVE",
            ]),
            list(&[
                "identifier",
                "v",
                "attribute",
                "v",
                "type",
                "VECTOR",
                "algorithm",
                "FLAT",
                "data_type",
                "FLOAT32",
                "dim",
                "2",
                "distance_metric",
                "L2",
            ]),
        ];
        let info = metadata(Reply::List(vec![]), hash_rule(), attributes);
        let definition = build_definition(&info, &data("items")).unwrap();
        assert_eq!(
            rendered(&definition).join(" "),
            "ON HASH PREFIX 1 item: SCHEMA name TEXT NOSTEM WEIGHT 2.0 SORTABLE UNF price NUMERIC SORTABLE tag TAG SEPARATOR ; CASESENSITIVE v VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2"
        );
    }

    #[test]
    fn keeps_aliases_and_stopwords() {
        let rule = Reply::List(vec![
            data("key_type"),
            data("JSON"),
            data("prefixes"),
            list(&["post:"]),
            data("default_score"),
            data("1"),
        ]);
        let mut info = metadata(
            Reply::List(vec![]),
            rule,
            vec![
                list(&[
                    "identifier",
                    "$.title",
                    "attribute",
                    "title",
                    "type",
                    "TEXT",
                    "WEIGHT",
                    "1",
                ]),
                list(&[
                    "identifier",
                    "$.tags[*]",
                    "attribute",
                    "tag",
                    "type",
                    "TAG",
                    "SEPARATOR",
                    "",
                ]),
            ],
        );
        let mut items: Vec<Reply> = info
            .iter()
            .flat_map(|(k, v)| [k.clone(), v.clone()])
            .collect();
        items.extend([data("stopwords_list"), list(&["the", "into"])]);
        info = Properties::from_list(&items).unwrap();
        let definition = build_definition(&info, &data("posts")).unwrap();
        assert_eq!(
            rendered(&definition).join(" "),
            "ON JSON PREFIX 1 post: STOPWORDS 2 into the SCHEMA $.title AS title TEXT WEIGHT 1.0 $.tags[*] AS tag TAG"
        );
    }

    #[test]
    fn rejects_unsupported_indexes() {
        let field = || {
            vec![list(&[
                "identifier",
                "n",
                "attribute",
                "n",
                "type",
                "NUMERIC",
            ])]
        };
        let message = |info: Properties| {
            build_definition(&info, &data("idx"))
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            message(metadata(list(&["NOOFFSETS"]), hash_rule(), field())),
            "unsupported search index options on b'idx'"
        );
        let mut rule = hash_rule();
        if let Reply::List(items) = &mut rule {
            items.extend([data("filter"), data("@n>1")]);
        }
        assert_eq!(
            message(metadata(Reply::List(vec![]), rule, field())),
            "unsupported search index options on b'idx'"
        );
        assert_eq!(
            message(metadata(
                Reply::List(vec![]),
                hash_rule(),
                vec![list(&["identifier", "g", "attribute", "g", "type", "GEO"])]
            )),
            "unsupported search field type on b'idx'"
        );
        assert_eq!(
            message(metadata(
                Reply::List(vec![]),
                hash_rule(),
                vec![list(&[
                    "identifier",
                    "n",
                    "attribute",
                    "n",
                    "type",
                    "NUMERIC",
                    "WITHSUFFIXTRIE"
                ])]
            )),
            "unsupported search field flags on b'idx'"
        );
        assert_eq!(
            message(metadata(
                Reply::List(vec![]),
                hash_rule(),
                vec![list(&[
                    "identifier",
                    "v",
                    "attribute",
                    "v",
                    "type",
                    "VECTOR",
                    "algorithm",
                    "HNSW"
                ])]
            )),
            "unsupported search field type on b'idx'"
        );
    }
}
