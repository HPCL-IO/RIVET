use crate::decode;
use crate::input::lax_integer;
use axum::http::{HeaderMap, header::CONTENT_TYPE};
use serde::Serialize;
use serde_json::{Map, Value as Json, json};

pub const NAME_LIMIT: usize = 128;
pub const LIST_LIMIT: usize = 4096;

#[derive(Debug, PartialEq)]
pub struct ArgumentList {
    pub name: String,
    pub args: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub struct Transaction {
    pub rollback: bool,
    pub commands: Vec<ArgumentList>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Location {
    Field(String),
    Index(usize),
}

impl From<&str> for Location {
    fn from(name: &str) -> Self {
        Self::Field(name.to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ValidationError {
    #[serde(rename = "type")]
    pub kind: String,
    pub loc: Vec<Location>,
    pub msg: String,
    pub input: Json,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ctx: Option<Map<String, Json>>,
}

#[derive(Debug, Serialize)]
pub struct HttpValidationError {
    pub detail: Vec<ValidationError>,
}

pub enum Body {
    Missing,
    Json(Json),
    Raw(String),
}

pub enum BodyFailure {
    Unreadable,
    Invalid(Box<ValidationError>),
}

fn problem(kind: &str, loc: Vec<Location>, msg: impl Into<String>, input: Json) -> ValidationError {
    ValidationError {
        kind: kind.to_owned(),
        loc,
        msg: msg.into(),
        input,
        ctx: None,
    }
}

fn with_context(mut error: ValidationError, context: Json) -> ValidationError {
    if let Json::Object(map) = context {
        error.ctx = Some(map);
    }
    error
}

fn child(loc: &[Location], item: impl Into<Location>) -> Vec<Location> {
    let mut path = loc.to_vec();
    path.push(item.into());
    path
}

impl From<usize> for Location {
    fn from(index: usize) -> Self {
        Self::Index(index)
    }
}

pub fn integer(place: &str, name: &str, raw: &str) -> Result<i128, Box<ValidationError>> {
    lax_integer(raw).ok_or_else(|| {
        Box::new(problem(
            "int_parsing",
            vec![place.into(), name.into()],
            "Input should be a valid integer, unable to parse string as an integer",
            Json::String(raw.to_owned()),
        ))
    })
}

pub fn is_json_content_type(headers: &HeaderMap) -> bool {
    let Some(value) = headers.get(CONTENT_TYPE) else {
        return false;
    };
    let text = String::from_utf8_lossy(value.as_bytes());
    let essence = text.split(';').next().unwrap_or_default().trim();
    let Some((main, sub)) = essence.split_once('/') else {
        return false;
    };
    let sub = sub.trim().to_ascii_lowercase();
    main.trim().eq_ignore_ascii_case("application") && (sub == "json" || sub.ends_with("+json"))
}

pub fn read_body(headers: &HeaderMap, bytes: &[u8]) -> Result<Body, BodyFailure> {
    if bytes.is_empty() {
        return Ok(Body::Missing);
    }
    if !is_json_content_type(headers) {
        return Ok(Body::Raw(String::from_utf8_lossy(bytes).into_owned()));
    }
    let Some(text) = decode::text(bytes) else {
        return Err(BodyFailure::Unreadable);
    };
    match serde_json::from_str::<Json>(&text) {
        Ok(Json::Null) => Ok(Body::Missing),
        Ok(value) => Ok(Body::Json(value)),
        Err(_) => {
            let Some(found) = decode::locate(&text) else {
                return Err(BodyFailure::Unreadable);
            };
            Err(BodyFailure::Invalid(Box::new(with_context(
                problem(
                    "json_invalid",
                    vec!["body".into(), Location::Index(found.position)],
                    "JSON decode error",
                    json!({}),
                ),
                json!({ "error": found.message }),
            ))))
        }
    }
}

fn object<'a>(
    value: &'a Json,
    loc: &[Location],
    errors: &mut Vec<ValidationError>,
) -> Option<&'a Map<String, Json>> {
    match value {
        Json::Object(map) => Some(map),
        other => {
            errors.push(problem(
                "model_attributes_type",
                loc.to_vec(),
                "Input should be a valid dictionary or object to extract fields from",
                other.clone(),
            ));
            None
        }
    }
}

fn missing(map: &Map<String, Json>, loc: Vec<Location>) -> ValidationError {
    problem("missing", loc, "Field required", Json::Object(map.clone()))
}

fn list<'a>(
    value: &'a Json,
    loc: Vec<Location>,
    minimum: usize,
    errors: &mut Vec<ValidationError>,
) -> Option<&'a [Json]> {
    let Json::Array(items) = value else {
        errors.push(problem(
            "list_type",
            loc,
            "Input should be a valid list",
            value.clone(),
        ));
        return None;
    };
    if items.len() > LIST_LIMIT {
        errors.push(with_context(
            problem(
                "too_long",
                loc,
                format!(
                    "List should have at most {LIST_LIMIT} items after validation, not {}",
                    items.len()
                ),
                value.clone(),
            ),
            json!({"field_type": "List", "max_length": LIST_LIMIT, "actual_length": items.len()}),
        ));
        return None;
    }
    if items.len() < minimum {
        let noun = if minimum == 1 { "item" } else { "items" };
        errors.push(with_context(
            problem(
                "too_short",
                loc,
                format!(
                    "List should have at least {minimum} {noun} after validation, not {}",
                    items.len()
                ),
                value.clone(),
            ),
            json!({"field_type": "List", "min_length": minimum, "actual_length": items.len()}),
        ));
        return None;
    }
    Some(items)
}

fn string(value: &Json, loc: Vec<Location>, errors: &mut Vec<ValidationError>) -> Option<String> {
    match value {
        Json::String(text) => Some(text.clone()),
        other => {
            errors.push(problem(
                "string_type",
                loc,
                "Input should be a valid string",
                other.clone(),
            ));
            None
        }
    }
}

fn command_name(
    value: &Json,
    loc: Vec<Location>,
    errors: &mut Vec<ValidationError>,
) -> Option<String> {
    let name = string(value, loc.clone(), errors)?;
    let length = name.chars().count();
    if length < 1 {
        errors.push(with_context(
            problem(
                "string_too_short",
                loc,
                "String should have at least 1 character",
                value.clone(),
            ),
            json!({"min_length": 1}),
        ));
        return None;
    }
    if length > NAME_LIMIT {
        errors.push(with_context(
            problem(
                "string_too_long",
                loc,
                format!("String should have at most {NAME_LIMIT} characters"),
                value.clone(),
            ),
            json!({"max_length": NAME_LIMIT}),
        ));
        return None;
    }
    Some(name)
}

pub fn argument_list(
    value: &Json,
    loc: &[Location],
    errors: &mut Vec<ValidationError>,
) -> Option<ArgumentList> {
    let map = object(value, loc, errors)?;
    let before = errors.len();
    let name = match map.get("name") {
        Some(value) => command_name(value, child(loc, "name"), errors),
        None => {
            errors.push(missing(map, child(loc, "name")));
            None
        }
    };
    let args = match map.get("args") {
        None => Some(Vec::new()),
        Some(value) => list(value, child(loc, "args"), 0, errors).and_then(|items| {
            let args_loc = child(loc, "args");
            let strings: Vec<Option<String>> = items
                .iter()
                .enumerate()
                .map(|(index, item)| string(item, child(&args_loc, index), errors))
                .collect();
            strings.into_iter().collect()
        }),
    };
    if errors.len() > before {
        return None;
    }
    Some(ArgumentList {
        name: name?,
        args: args?,
    })
}

fn boolean(value: &Json, loc: Vec<Location>, errors: &mut Vec<ValidationError>) -> Option<bool> {
    let parsing = |errors: &mut Vec<ValidationError>| {
        errors.push(problem(
            "bool_parsing",
            loc.clone(),
            "Input should be a valid boolean, unable to interpret input",
            value.clone(),
        ));
        None
    };
    let typed = |errors: &mut Vec<ValidationError>| {
        errors.push(problem(
            "bool_type",
            loc.clone(),
            "Input should be a valid boolean",
            value.clone(),
        ));
        None
    };
    match value {
        Json::Bool(flag) => Some(*flag),
        Json::String(text) => match text.to_ascii_lowercase().as_str() {
            "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
            "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
            _ => parsing(errors),
        },
        Json::Number(number) => {
            if let Some(integer) = number.as_i64() {
                match integer {
                    0 => Some(false),
                    1 => Some(true),
                    _ => parsing(errors),
                }
            } else if number.as_u64().is_some() {
                parsing(errors)
            } else {
                match number.as_f64() {
                    Some(0.0) => Some(false),
                    Some(1.0) => Some(true),
                    _ => typed(errors),
                }
            }
        }
        _ => typed(errors),
    }
}

pub fn transaction(
    value: &Json,
    loc: &[Location],
    errors: &mut Vec<ValidationError>,
) -> Option<Transaction> {
    let map = object(value, loc, errors)?;
    let before = errors.len();
    let rollback = match map.get("rollback") {
        None => Some(true),
        Some(value) => boolean(value, child(loc, "rollback"), errors),
    };
    let commands = match map.get("commands") {
        None => {
            errors.push(missing(map, child(loc, "commands")));
            None
        }
        Some(value) => list(value, child(loc, "commands"), 1, errors).and_then(|items| {
            let commands_loc = child(loc, "commands");
            let parsed: Vec<Option<ArgumentList>> = items
                .iter()
                .enumerate()
                .map(|(index, item)| argument_list(item, &child(&commands_loc, index), errors))
                .collect();
            parsed.into_iter().collect()
        }),
    };
    if errors.len() > before {
        return None;
    }
    Some(Transaction {
        rollback: rollback?,
        commands: commands?,
    })
}

pub fn body_value(body: Body, errors: &mut Vec<ValidationError>) -> Option<Json> {
    match body {
        Body::Json(value) => Some(value),
        Body::Raw(text) => {
            errors.push(problem(
                "model_attributes_type",
                vec!["body".into()],
                "Input should be a valid dictionary or object to extract fields from",
                Json::String(text),
            ));
            None
        }
        Body::Missing => {
            errors.push(problem(
                "missing",
                vec!["body".into()],
                "Field required",
                Json::Null,
            ));
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered(errors: &[ValidationError]) -> Json {
        serde_json::to_value(errors).unwrap()
    }

    fn validate_arguments(value: Json) -> Result<ArgumentList, Json> {
        let mut errors = Vec::new();
        argument_list(&value, &["body".into()], &mut errors).ok_or_else(|| rendered(&errors))
    }

    fn validate_transaction(value: Json) -> Result<Transaction, Json> {
        let mut errors = Vec::new();
        transaction(&value, &["body".into()], &mut errors).ok_or_else(|| rendered(&errors))
    }

    #[test]
    fn accepts_argument_lists() {
        assert_eq!(
            validate_arguments(json!({"name": "GET", "args": ["aw=="], "other": 1})).unwrap(),
            ArgumentList {
                name: "GET".into(),
                args: vec!["aw==".into()]
            }
        );
        assert_eq!(
            validate_arguments(json!({"name": "😀".repeat(128)}))
                .unwrap()
                .args,
            Vec::<String>::new()
        );
    }

    #[test]
    fn reports_argument_list_problems_like_fastapi() {
        assert_eq!(
            validate_arguments(json!({"args": 1})).unwrap_err(),
            json!([
                {"type": "missing", "loc": ["body", "name"], "msg": "Field required", "input": {"args": 1}},
                {"type": "list_type", "loc": ["body", "args"], "msg": "Input should be a valid list", "input": 1}
            ])
        );
        assert_eq!(
            validate_arguments(json!({"name": ""})).unwrap_err(),
            json!([{"type": "string_too_short", "loc": ["body", "name"], "msg": "String should have at least 1 character", "input": "", "ctx": {"min_length": 1}}])
        );
        assert_eq!(
            validate_arguments(json!({"name": "A".repeat(129)})).unwrap_err()[0]["type"],
            "string_too_long"
        );
        assert_eq!(
            validate_arguments(json!({"name": 5, "args": [1, "eA==", null]})).unwrap_err(),
            json!([
                {"type": "string_type", "loc": ["body", "name"], "msg": "Input should be a valid string", "input": 5},
                {"type": "string_type", "loc": ["body", "args", 0], "msg": "Input should be a valid string", "input": 1},
                {"type": "string_type", "loc": ["body", "args", 2], "msg": "Input should be a valid string", "input": null}
            ])
        );
        let many = json!({"name": "GET", "args": vec![1; 4097]});
        let errors = validate_arguments(many).unwrap_err();
        assert_eq!(errors.as_array().unwrap().len(), 1);
        assert_eq!(
            errors[0]["msg"],
            "List should have at most 4096 items after validation, not 4097"
        );
        assert_eq!(
            errors[0]["ctx"],
            json!({"field_type": "List", "max_length": 4096, "actual_length": 4097})
        );
        assert_eq!(
            validate_arguments(json!([1, 2])).unwrap_err(),
            json!([{"type": "model_attributes_type", "loc": ["body"], "msg": "Input should be a valid dictionary or object to extract fields from", "input": [1, 2]}])
        );
    }

    #[test]
    fn validates_transactions_like_fastapi() {
        let accepted =
            validate_transaction(json!({"rollback": "yes", "commands": [{"name": "PING"}]}))
                .unwrap();
        assert!(accepted.rollback);
        assert_eq!(accepted.commands.len(), 1);
        assert!(
            !validate_transaction(json!({"rollback": 0, "commands": [{"name": "PING"}]}))
                .unwrap()
                .rollback
        );
        assert!(
            validate_transaction(json!({"rollback": 1.0, "commands": [{"name": "PING"}]}))
                .unwrap()
                .rollback
        );
        assert!(
            validate_transaction(json!({"commands": [{"name": "PING"}]}))
                .unwrap()
                .rollback
        );
        for (value, kind) in [
            (json!(2), "bool_parsing"),
            (json!("maybe"), "bool_parsing"),
            (json!(" yes"), "bool_parsing"),
            (json!(null), "bool_type"),
            (json!(0.5), "bool_type"),
            (json!([]), "bool_type"),
        ] {
            let errors =
                validate_transaction(json!({"rollback": value, "commands": [{"name": "PING"}]}))
                    .unwrap_err();
            assert_eq!(errors[0]["type"], kind, "{value}");
        }
        assert_eq!(
            validate_transaction(json!({"commands": []})).unwrap_err(),
            json!([{"type": "too_short", "loc": ["body", "commands"], "msg": "List should have at least 1 item after validation, not 0", "input": [], "ctx": {"field_type": "List", "min_length": 1, "actual_length": 0}}])
        );
        assert_eq!(
            validate_transaction(json!({})).unwrap_err(),
            json!([{"type": "missing", "loc": ["body", "commands"], "msg": "Field required", "input": {}}])
        );
        assert_eq!(
            validate_transaction(json!({"commands": [{"name": ""}, {"args": []}]})).unwrap_err(),
            json!([
                {"type": "string_too_short", "loc": ["body", "commands", 0, "name"], "msg": "String should have at least 1 character", "input": "", "ctx": {"min_length": 1}},
                {"type": "missing", "loc": ["body", "commands", 1, "name"], "msg": "Field required", "input": {"args": []}}
            ])
        );
    }

    #[test]
    fn parses_path_integers() {
        assert_eq!(integer("path", "database", " 1_0").unwrap(), 10);
        assert_eq!(
            serde_json::to_value(integer("path", "database", "abc").unwrap_err()).unwrap(),
            json!({"type": "int_parsing", "loc": ["path", "database"], "msg": "Input should be a valid integer, unable to parse string as an integer", "input": "abc"})
        );
    }

    fn headers(content_type: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, content_type.parse().unwrap());
        headers
    }

    #[test]
    fn reads_json_bodies_only_with_json_media_types() {
        for value in [
            "application/json",
            "Application/JSON; charset=utf-8",
            "application/vnd.x+json",
        ] {
            assert!(is_json_content_type(&headers(value)), "{value}");
        }
        for value in ["text/plain", "application/jsonx", "json", ""] {
            assert!(!is_json_content_type(&headers(value)), "{value}");
        }
        assert!(!is_json_content_type(&HeaderMap::new()));
        assert!(matches!(
            read_body(&headers("application/json"), b""),
            Ok(Body::Missing)
        ));
        assert!(matches!(
            read_body(&headers("application/json"), b"null"),
            Ok(Body::Missing)
        ));
        assert!(
            matches!(read_body(&headers("text/plain"), b"{}"), Ok(Body::Raw(text)) if text == "{}")
        );
        assert!(matches!(
            read_body(&headers("application/json"), b"\xff"),
            Err(BodyFailure::Unreadable)
        ));
    }

    fn decode_error(text: &str) -> Json {
        match read_body(&headers("application/json"), text.as_bytes()) {
            Err(BodyFailure::Invalid(error)) => serde_json::to_value(error).unwrap(),
            _ => panic!("expected a decode error for {text}"),
        }
    }

    #[test]
    fn reports_json_decode_errors_like_python() {
        assert_eq!(
            decode_error("{\"name\": "),
            json!({"type": "json_invalid", "loc": ["body", 9], "msg": "JSON decode error", "input": {}, "ctx": {"error": "Expecting value"}})
        );
        assert_eq!(
            decode_error("{\"name\": \"PING\",\n \"args\": [x]}")["loc"],
            json!(["body", 27])
        );
        assert_eq!(decode_error("{\"a\": 1} x")["ctx"]["error"], "Extra data");
        assert_eq!(decode_error("{\"a\": 1} x")["loc"], json!(["body", 9]));
        assert_eq!(
            decode_error("{\"a\" 1}")["ctx"]["error"],
            "Expecting ':' delimiter"
        );
        assert_eq!(
            decode_error("[1 2]")["ctx"]["error"],
            "Expecting ',' delimiter"
        );
        assert_eq!(
            decode_error("{1: 2}")["ctx"]["error"],
            "Expecting property name enclosed in double quotes"
        );
        assert_eq!(
            decode_error("[1")["ctx"]["error"],
            "Expecting ',' delimiter"
        );
        assert_eq!(
            decode_error("{")["ctx"]["error"],
            "Expecting property name enclosed in double quotes"
        );
        assert_eq!(decode_error("{\"é\": x}")["loc"], json!(["body", 6]));
    }
}
