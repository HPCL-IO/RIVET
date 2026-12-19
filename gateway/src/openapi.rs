use serde_json::json;
use utoipa::openapi::{
    ArrayBuilder, ComponentsBuilder, ContentBuilder, HttpMethod, InfoBuilder, ObjectBuilder,
    OpenApi, OpenApiBuilder, PathItem, PathsBuilder, Ref, RefOr, Required, ResponseBuilder, Schema,
    Type,
    extensions::Extensions,
    path::{OperationBuilder, ParameterBuilder, ParameterIn},
    request_body::RequestBodyBuilder,
    schema::{AnyOfBuilder, SchemaType},
};

pub const TITLE: &str = "RIVET Server API";
const JSON: &str = "application/json";

fn reference(name: &str) -> RefOr<Schema> {
    Ref::from_schema_name(name).into()
}

fn typed(kind: Type, title: &str) -> ObjectBuilder {
    ObjectBuilder::new().schema_type(kind).title(Some(title))
}

fn path_database() -> ParameterBuilder {
    ParameterBuilder::new()
        .name("database")
        .parameter_in(ParameterIn::Path)
        .required(Required::True)
        .schema(Some(typed(Type::Integer, "Database")))
}

fn header_authorization() -> ParameterBuilder {
    let mut title = Extensions::default();
    title.insert("title".to_owned(), json!("Authorization"));
    let optional_string = AnyOfBuilder::new()
        .item(ObjectBuilder::new().schema_type(Type::String))
        .item(ObjectBuilder::new().schema_type(Type::Null))
        .extensions(Some(title));
    ParameterBuilder::new()
        .name("authorization")
        .parameter_in(ParameterIn::Header)
        .required(Required::False)
        .schema(Some(optional_string))
}

fn query_pattern() -> ParameterBuilder {
    ParameterBuilder::new()
        .name("pattern")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .schema(Some(
            typed(Type::String, "Pattern").default(Some(json!("*"))),
        ))
}

fn json_body(schema: &str) -> RequestBodyBuilder {
    RequestBodyBuilder::new()
        .content(
            JSON,
            ContentBuilder::new()
                .schema(Some(reference(schema)))
                .build(),
        )
        .required(Some(Required::True))
}

fn operation(
    id: &str,
    summary: &str,
    description: &str,
    parameters: Vec<ParameterBuilder>,
) -> OperationBuilder {
    let any = ObjectBuilder::new().schema_type(SchemaType::AnyValue);
    let invalid = ResponseBuilder::new()
        .description("Validation Error")
        .content(
            JSON,
            ContentBuilder::new()
                .schema(Some(reference("HTTPValidationError")))
                .build(),
        );
    OperationBuilder::new()
        .summary(Some(summary))
        .description(Some(description))
        .operation_id(Some(id))
        .parameters(Some(parameters))
        .response(
            "200",
            ResponseBuilder::new()
                .description("Successful Response")
                .content(JSON, ContentBuilder::new().schema(Some(any)).build()),
        )
        .response("422", invalid)
}

fn argument_list() -> ObjectBuilder {
    ObjectBuilder::new()
        .title(Some("ArgumentList"))
        .property(
            "name",
            typed(Type::String, "Name")
                .min_length(Some(1))
                .max_length(Some(128)),
        )
        .property(
            "args",
            ArrayBuilder::new()
                .items(ObjectBuilder::new().schema_type(Type::String))
                .max_items(Some(4096))
                .title(Some("Args"))
                .description(Some("Base64-encoded binary arguments")),
        )
        .required("name")
}

fn transaction() -> ObjectBuilder {
    ObjectBuilder::new()
        .title(Some("Transaction"))
        .property(
            "rollback",
            typed(Type::Boolean, "Rollback").default(Some(json!(true))),
        )
        .property(
            "commands",
            ArrayBuilder::new()
                .items(reference("ArgumentList"))
                .min_items(Some(1))
                .max_items(Some(4096))
                .title(Some("Commands")),
        )
        .required("commands")
}

fn validation_error() -> ObjectBuilder {
    let location = AnyOfBuilder::new()
        .item(ObjectBuilder::new().schema_type(Type::String))
        .item(ObjectBuilder::new().schema_type(Type::Integer));
    ObjectBuilder::new()
        .title(Some("ValidationError"))
        .property(
            "loc",
            ArrayBuilder::new().items(location).title(Some("Location")),
        )
        .property("msg", typed(Type::String, "Message"))
        .property("type", typed(Type::String, "Error Type"))
        .property(
            "input",
            ObjectBuilder::new()
                .schema_type(SchemaType::AnyValue)
                .title(Some("Input")),
        )
        .property("ctx", typed(Type::Object, "Context"))
        .required("loc")
        .required("msg")
        .required("type")
}

fn http_validation_error() -> ObjectBuilder {
    ObjectBuilder::new()
        .title(Some("HTTPValidationError"))
        .property(
            "detail",
            ArrayBuilder::new()
                .items(reference("ValidationError"))
                .title(Some("Detail")),
        )
}

pub fn document() -> OpenApi {
    let execute = operation(
        "command_v1_databases__database__execute_post",
        "Command",
        "Execute one stateless command. Binary reply values use base64.",
        vec![path_database(), header_authorization()],
    )
    .request_body(Some(json_body("ArgumentList").build()));
    let transactions = operation(
        "transaction_v1_databases__database__transactions_post",
        "Transaction",
        "Execute the batch on a single connection.",
        vec![path_database(), header_authorization()],
    )
    .request_body(Some(json_body("Transaction").build()));
    let snapshot = operation(
        "snapshot_v1_databases__database__snapshot_get",
        "Snapshot",
        "Return a filtered snapshot and its starting cursor.",
        vec![path_database(), query_pattern(), header_authorization()],
    );
    let text = ObjectBuilder::new().schema_type(Type::String);
    let metrics = operation(
        "metrics_metrics_get",
        "Metrics",
        "Export numeric counters and gauges from the upstream server.",
        vec![header_authorization()],
    )
    .response(
        "200",
        ResponseBuilder::new()
            .description("Successful Response")
            .content(
                "text/plain",
                ContentBuilder::new().schema(Some(text)).build(),
            ),
    );
    let paths = PathsBuilder::new()
        .path(
            "/v1/databases/{database}/execute",
            PathItem::new(HttpMethod::Post, execute),
        )
        .path(
            "/v1/databases/{database}/transactions",
            PathItem::new(HttpMethod::Post, transactions),
        )
        .path(
            "/v1/databases/{database}/snapshot",
            PathItem::new(HttpMethod::Get, snapshot),
        )
        .path("/metrics", PathItem::new(HttpMethod::Get, metrics));
    let components = ComponentsBuilder::new()
        .schema("ArgumentList", argument_list())
        .schema("HTTPValidationError", http_validation_error())
        .schema("Transaction", transaction())
        .schema("ValidationError", validation_error())
        .build();
    OpenApiBuilder::new()
        .info(InfoBuilder::new().title(TITLE).version("1"))
        .paths(paths)
        .components(Some(components))
        .build()
}

pub fn swagger_page() -> String {
    format!(
        r##"<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<link type="text/css" rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css">
<title>{TITLE} - Swagger UI</title>
</head>
<body>
<div id="swagger-ui">
</div>
<script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>
const ui = SwaggerUIBundle({{
    url: '/openapi.json',
    "dom_id": "#swagger-ui",
    "layout": "BaseLayout",
    "deepLinking": true,
    "showExtensions": true,
    "showCommonExtensions": true,
    presets: [
        SwaggerUIBundle.presets.apis,
        SwaggerUIBundle.SwaggerUIStandalonePreset
    ],
}})
</script>
</body>
</html>
"##
    )
}

pub fn redoc_page() -> String {
    format!(
        r##"<!DOCTYPE html>
<html>
<head>
<title>{TITLE} - ReDoc</title>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1">
<link href="https://fonts.googleapis.com/css?family=Montserrat:300,400,700|Roboto:300,400,700" rel="stylesheet">
<style>
  body {{
    margin: 0;
    padding: 0;
  }}
</style>
</head>
<body>
<noscript>
    ReDoc requires Javascript to function. Please enable it to browse the documentation.
</noscript>
<redoc spec-url="/openapi.json"></redoc>
<script src="https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.js"> </script>
</body>
</html>
"##
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn rendered() -> Value {
        serde_json::to_value(document()).unwrap()
    }

    #[test]
    fn documents_the_http_api() {
        let document = rendered();
        assert_eq!(document["openapi"], "3.1.0");
        assert_eq!(
            document["info"],
            json!({"title": "RIVET Server API", "version": "1"})
        );
        let paths: Vec<&String> = document["paths"].as_object().unwrap().keys().collect();
        assert_eq!(
            paths,
            [
                "/v1/databases/{database}/execute",
                "/v1/databases/{database}/transactions",
                "/v1/databases/{database}/snapshot",
                "/metrics"
            ]
        );
        let execute = &document["paths"]["/v1/databases/{database}/execute"]["post"];
        assert_eq!(
            execute["operationId"],
            "command_v1_databases__database__execute_post"
        );
        assert_eq!(execute["summary"], "Command");
        assert_eq!(
            execute["parameters"],
            json!([
                {"name": "database", "in": "path", "required": true, "schema": {"type": "integer", "title": "Database"}},
                {"name": "authorization", "in": "header", "required": false, "schema": {"anyOf": [{"type": "string"}, {"type": "null"}], "title": "Authorization"}}
            ])
        );
        assert_eq!(
            execute["requestBody"],
            json!({"content": {"application/json": {"schema": {"$ref": "#/components/schemas/ArgumentList"}}}, "required": true})
        );
        assert_eq!(
            execute["responses"],
            json!({
                "200": {"description": "Successful Response", "content": {"application/json": {"schema": {}}}},
                "422": {"description": "Validation Error", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/HTTPValidationError"}}}}
            })
        );
        let snapshot = &document["paths"]["/v1/databases/{database}/snapshot"]["get"];
        assert_eq!(
            snapshot["parameters"][1],
            json!({"name": "pattern", "in": "query", "required": false, "schema": {"type": "string", "title": "Pattern", "default": "*"}})
        );
        assert_eq!(
            document["paths"]["/metrics"]["get"]["responses"]["200"],
            json!({"description": "Successful Response", "content": {"text/plain": {"schema": {"type": "string"}}}})
        );
    }

    #[test]
    fn documents_request_schemas() {
        let schemas = &rendered()["components"]["schemas"];
        assert_eq!(
            schemas["ArgumentList"],
            json!({
                "type": "object",
                "title": "ArgumentList",
                "required": ["name"],
                "properties": {
                    "name": {"type": "string", "title": "Name", "maxLength": 128, "minLength": 1},
                    "args": {"type": "array", "title": "Args", "description": "Base64-encoded binary arguments", "items": {"type": "string"}, "maxItems": 4096}
                }
            })
        );
        assert_eq!(
            schemas["Transaction"]["properties"]["rollback"],
            json!({"type": "boolean", "title": "Rollback", "default": true})
        );
        assert_eq!(schemas["Transaction"]["required"], json!(["commands"]));
        assert_eq!(
            schemas["ValidationError"]["properties"]["input"],
            json!({"title": "Input"})
        );
        assert_eq!(
            schemas["ValidationError"]["properties"]["loc"]["items"],
            json!({"anyOf": [{"type": "string"}, {"type": "integer"}]})
        );
        assert_eq!(
            schemas["HTTPValidationError"]["properties"]["detail"]["items"],
            json!({"$ref": "#/components/schemas/ValidationError"})
        );
    }

    #[test]
    fn serves_documentation_pages_without_bundled_assets() {
        assert!(swagger_page().contains("url: '/openapi.json'"));
        assert!(swagger_page().contains("<title>RIVET Server API - Swagger UI</title>"));
        assert!(redoc_page().contains(r#"<redoc spec-url="/openapi.json"></redoc>"#));
    }
}
