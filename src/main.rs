use actix_cors::Cors;
use actix_web::{post, web, App, HttpResponse, HttpServer, Responder};
use kafka::client::KafkaClient;
use kafka::consumer::{Consumer, FetchOffset, GroupOffsetStorage};
use serde::Deserialize;
use std::fs::OpenOptions;
use std::io::Write;
use std::str::from_utf8;
use std::sync::Mutex;

struct AppState {
    consumer: Mutex<Option<ConnectParameters>>,
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let state = web::Data::new(AppState {
        consumer: Mutex::new(None),
    });

    HttpServer::new(move || {
        let cors = Cors::default()
            .allow_any_origin()
            .allowed_methods(vec!["POST", "OPTIONS"])
            .allow_any_header()
            .max_age(3600);

        App::new()
            .app_data(state.clone())
            .wrap(cors)
            .service(web::scope("/api").service(connect).service(download))
    })
    .bind(("localhost", 8081))?
    .run()
    .await
}

#[post("/connect")]
async fn connect(
    connect_params: web::Json<ConnectParameters>,
    state: web::Data<AppState>,
) -> impl Responder {
    let mut client = KafkaClient::new(vec![connect_params.bootstrap_servers.clone()]);
    client.load_metadata_all().expect("Can not load metadata");
    let topics = client.topics();
    let topics = topics
        .iter()
        .map(|topic| topic.name().to_owned())
        .collect::<Vec<String>>();

    let mut conn = state.consumer.lock().unwrap();
    *conn = Some(connect_params.clone());

    HttpResponse::Ok().json(topics)
}

#[post("/download")]
async fn download(
    download_params: web::Json<DownloadParameters>,
    state: web::Data<AppState>,
) -> impl Responder {
    let topic = download_params.topic.clone();
    let file_path = &download_params.file_path;
    let filter_text = &download_params.filter_text;

    let conn = state.consumer.lock().unwrap();
    let connect_params = match &*conn {
        Some(p) => p,
        None => return HttpResponse::BadRequest().body("Not connected. Please connect first."),
    };

    let mut con = Consumer::from_hosts(vec![connect_params.bootstrap_servers.clone()])
        .with_topic(topic)
        .with_group(connect_params.client_id.clone())
        .with_fallback_offset(FetchOffset::Earliest)
        .with_offset_storage(Some(GroupOffsetStorage::Kafka))
        .create()
        .unwrap();

    let mss = con.poll().unwrap();
    if mss.is_empty() {
        println!("No messages available right now.");
        return HttpResponse::NoContent().body("");
    }

    for mess in mss.iter() {
        for message in mess.messages() {
            let message = from_utf8(message.value).unwrap();

            if let Some(filter_text) = filter_text
                && !message.contains(filter_text)
            {
                continue;
            }

            let mut file = OpenOptions::new().append(true).open(file_path).unwrap();

            if let Err(e) = writeln!(file, "{}", message) {
                eprintln!("Couldn't write to file: {}", e);
            }
        }
        let _ = con.consume_messageset(mess);
    }

    con.commit_consumed().expect("Can not commit messages");

    HttpResponse::Ok().body("Download completed")
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
struct ConnectParameters {
    bootstrap_servers: String,
    client_id: String,
    password: Option<String>,
    username: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DownloadParameters {
    topic: String,
    file_path: String,
    filter_text: Option<String>,
}
