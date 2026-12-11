use actix_web::{App, HttpResponse, HttpServer, delete, get, post, web};
use rivet_kv::Rivet;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, env, io, num::NonZeroUsize};
use utoipa_actix_web::{AppExt, service_config::ServiceConfig};

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
struct ListFilter {
    prefix: Option<String>,
}

#[utoipa::path(params(ListFilter), responses((status=200, body=BTreeMap<String, Value>), (status=400)))]
#[get("/list")]
async fn list(db: web::Data<Rivet>, query: web::Query<ListFilter>) -> HttpResponse {
    let (entries, _) = db.snapshot();
    let result: BTreeMap<_, Value> = entries
        .into_iter()
        .filter(|(key, _)| query.prefix.as_ref().is_none_or(|s| key.contains(s)))
        .map(|(key, entry)| {
            (
                key.to_string(),
                serde_json::from_slice(&entry.value).unwrap_or(Value::Null),
            )
        })
        .collect();
    HttpResponse::Ok().json(result)
}

#[utoipa::path(params(("key" = String, Path)), responses((status=200,body=String),(status=404)))]
#[get("/{key}")]
async fn read(db: web::Data<Rivet>, key: web::Path<String>) -> HttpResponse {
    match db.get(&key) {
        Some(entry) => HttpResponse::Ok().body(entry.value),
        None => HttpResponse::NotFound().body("Key not found"),
    }
}

#[utoipa::path(params(("key" = String, Path)), responses((status=200,body=String),(status=404)))]
#[get("/{key}/once")]
async fn once(db: web::Data<Rivet>, key: web::Path<String>) -> HttpResponse {
    match db.take(&key) {
        Some(entry) => HttpResponse::Ok().body(entry.value),
        None => HttpResponse::NotFound().body("Key not found"),
    }
}

#[utoipa::path(params(("key" = String, Path)),request_body=String,responses((status=200),(status=409)))]
#[post("/{key}")]
async fn create(db: web::Data<Rivet>, key: web::Path<String>, value: String) -> HttpResponse {
    match db.create(key.into_inner(), value) {
        Ok(_) => HttpResponse::Ok().finish(),
        Err(_) => HttpResponse::Conflict().finish(),
    }
}

#[utoipa::path(params(("key" = String, Path)),request_body=String,responses((status=200)))]
#[post("/{key}/replace")]
async fn replace(db: web::Data<Rivet>, key: web::Path<String>, value: String) -> HttpResponse {
    db.put(key.into_inner(), value);
    HttpResponse::Ok().finish()
}

#[utoipa::path(params(("key" = String, Path)),responses((status=200),(status=404)))]
#[delete("/{key}")]
async fn remove(db: web::Data<Rivet>, key: web::Path<String>) -> HttpResponse {
    match db.take(&key) {
        Some(_) => HttpResponse::Ok().finish(),
        None => HttpResponse::NotFound().finish(),
    }
}

fn routes(cfg: &mut ServiceConfig<'_>) {
    cfg.service(list)
        .service(read)
        .service(once)
        .service(create)
        .service(replace)
        .service(remove);
}

#[actix_web::main]
async fn main() -> io::Result<()> {
    if env::args().nth(1).as_deref() == Some("--openapi") {
        let (_, api) = App::new()
            .into_utoipa_app()
            .configure(routes)
            .split_for_parts();
        println!("{}", api.to_pretty_json()?);
        return Ok(());
    }
    let addr = env::var("RIVET_BIND").unwrap_or_else(|_| "127.0.0.1:6543".into());
    let db = web::Data::new(Rivet::new(NonZeroUsize::new(4096).unwrap()));
    HttpServer::new(move || {
        App::new()
            .app_data(db.clone())
            .into_utoipa_app()
            .configure(routes)
            .split_for_parts()
            .0
    })
    .bind(addr)?
    .run()
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{http::StatusCode, test};

    #[actix_web::test]
    async fn documented_routes_and_responses() {
        let (app, api) = App::new()
            .app_data(web::Data::new(Rivet::new(NonZeroUsize::new(8).unwrap())))
            .into_utoipa_app()
            .configure(routes)
            .split_for_parts();
        let spec = serde_json::to_value(api).unwrap();
        for (path, method) in [
            ("/list", "get"),
            ("/{key}", "get"),
            ("/{key}", "post"),
            ("/{key}", "delete"),
            ("/{key}/once", "get"),
            ("/{key}/replace", "post"),
        ] {
            assert!(spec["paths"][path][method].is_object(), "{method} {path}");
        }
        let srv = test::init_service(app).await;
        for (method, path, payload, status, body) in [
            ("POST", "/dev42", "17", 200, ""),
            ("POST", "/dev42", "19", 409, ""),
            ("GET", "/list?prefix=v4", "", 200, "{\"dev42\":17}"),
            ("GET", "/dev42", "", 200, "17"),
            ("GET", "/dev42/once", "", 200, "17"),
            ("GET", "/dev42/once", "", 404, "Key not found"),
            ("POST", "/dev42/replace", "new", 200, ""),
            ("DELETE", "/dev42", "", 200, ""),
            ("DELETE", "/dev42", "", 404, ""),
        ] {
            let req = test::TestRequest::default()
                .method(method.parse().unwrap())
                .uri(path)
                .set_payload(payload)
                .to_request();
            let response = test::call_service(&srv, req).await;
            assert_eq!(response.status(), StatusCode::from_u16(status).unwrap());
            assert_eq!(test::read_body(response).await.as_ref(), body.as_bytes());
        }
    }
}
