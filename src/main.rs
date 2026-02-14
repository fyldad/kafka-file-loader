use actix_cors::Cors;
use actix_web::{App, HttpResponse, HttpServer, Responder, post, web};
use rdkafka::{ClientConfig, Message};
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, CommitMode};
use rdkafka::consumer::{Consumer, StreamConsumer};
use serde::Deserialize;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Mutex;
use std::time::Duration;
use log::{info, warn};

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
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &connect_params.bootstrap_servers)
        .create()
        .expect("Failed to create Kafka consumer");

    let metadata = consumer
        .fetch_metadata(None, Duration::from_secs(10))
        .expect("Failed to fetch metadata");

    let topics = metadata
        .topics().iter()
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
    let topic = &download_params.topic;
    let file_path = &download_params.file_path;
    let filter_text = &download_params.filter_text;

    let conn = state.consumer.lock().unwrap();
    let connect_params = match &*conn {
        Some(p) => p,
        None => return HttpResponse::BadRequest().body("Not connected. Please connect first."),
    };

    let mut config = ClientConfig::new();
    config
        .set("group.id", &connect_params.client_id)
        .set("bootstrap.servers", &connect_params.bootstrap_servers)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "smallest")
        .set_log_level(RDKafkaLogLevel::Debug);

    if let (Some(username), Some(password)) =
        (&connect_params.username, &connect_params.password) {
        config.set("security.protocol", "SASL_SSL");
        config.set("sasl.mechanisms", "PLAIN");
        config.set("sasl.username", username);
        config.set("sasl.password", password);
    }

    let consumer: StreamConsumer = config.create().expect("Consumer creation failed");

    consumer
        .subscribe(&[topic.as_str()])
        .expect("Can't subscribe to specified topic");

    loop {
        match consumer.recv().await {
            Err(e) => warn!("Kafka error: {}", e),
            Ok(m) => {
                let payload = match m.payload_view::<str>() {
                    None => "",
                    Some(Ok(s)) => s,
                    Some(Err(e)) => {
                        warn!("Error while deserializing message payload: {:?}", e);
                        ""
                    }
                };
                info!(
                        "key: '{:?}', payload: '{}', topic: {}, partition: {}, offset: {}, timestamp: {:?}",
                        m.key(),
                        payload,
                        m.topic(),
                        m.partition(),
                        m.offset(),
                        m.timestamp()
                    );

                // if let Some(filter_text) = filter_text
                //     && !payload.contains(filter_text)
                // {
                //     continue;
                // }

                let mut file = OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(file_path).unwrap();
                if let Err(e) = writeln!(file, "{}", payload) {
                    eprintln!("Couldn't write to file: {}", e);
                }
                consumer.commit_message(&m, CommitMode::Async).unwrap();
            }
        };
    }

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
