use actix_web::{
    get, put,
    web::{self, Json, Path},
    HttpResponse, Responder,
};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{error, info};

use crate::LsmEngine;

#[put("/probe/{probe_id}/event/{event_id}")]
pub async fn update_probe(
    path: web::Path<(String, String)>,
    request_payload: Json<ProbePayload>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let (probe_id, event_id) = path.into_inner();
    let payload = request_payload.into_inner();
    info!("{:?}", payload);
    let start = SystemTime::now();
    let since_the_epoch = start
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards");
    let event_transmission_time = payload.eventTransmissionTime;
    let event_received_time = since_the_epoch.as_millis();

    let probe_value = ProbeValue {
        eventId: event_id.clone(),
        messageType: payload.messageType,
        messageData: payload.messageData,
        eventReceivedTime: event_received_time,
    };

    let serialized_value = serde_json::to_string(&probe_value);
    match serialized_value {
        Ok(value) => {
            let id = probe_id.clone();
            if let Err(e) = engine.set(probe_id, value, event_transmission_time).await {
                error!("Could not save event {} for probe {}: {}", event_id, id, e);
                return HttpResponse::InternalServerError().body("Could not save the event");
            }
            let probe_response = ProbeResponse {
                probeId: id,
                eventId: event_id,
                messageType: probe_value.messageType,
                messageData: probe_value.messageData,
                eventReceivedTime: event_received_time,
                eventTransmissionTime: event_transmission_time,
            };
            HttpResponse::Ok().json(probe_response)
        }
        Err(e) => {
            info!("Could not serialize the values {}", e);
            HttpResponse::BadRequest().body("Error in serializing")
        }
    }
}

#[get("/probe/{probe_id}/latest")]
pub async fn get_probe(
    probe_id: web::Path<String>,
    engine: web::Data<LsmEngine>,
) -> impl Responder {
    let probe_id = probe_id.into_inner();
    let record = match engine.get(probe_id.clone()).await {
        Ok(record) => record,
        Err(e) => {
            error!("Could not read probe {}: {}", probe_id, e);
            return HttpResponse::InternalServerError().body("Could not read the probe");
        }
    };
    // The key can also hold a value that was not written by the probe route.
    let response = record
        .and_then(|record| get_probe_response(probe_id, record.value?, record.timestamp).ok());
    match response {
        Some(probe_response) => HttpResponse::Ok().json(probe_response),
        None => HttpResponse::NotFound().body("Required probe not found"),
    }
}

pub fn get_probe_response(
    probe_id: String,
    value: String,
    event_transmission_time: u128,
) -> serde_json::Result<ProbeResponse> {
    let probe_value: ProbeValue = serde_json::from_str(&value)?;
    Ok(ProbeResponse {
        probeId: probe_id,
        eventId: probe_value.eventId,
        messageType: probe_value.messageType,
        eventTransmissionTime: event_transmission_time,
        messageData: probe_value.messageData,
        eventReceivedTime: probe_value.eventReceivedTime,
    })
}

#[derive(Deserialize)]
struct Info {
    username: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProbePayload {
    probeId: String,
    eventId: String,
    messageType: String,
    eventTransmissionTime: u128,
    messageData: Vec<Message>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Message {
    measureName: String,
    measureCode: MeasureCode,
    measureUnit: String,
    measureValue: String,
    measureValueDescription: String,
    measureType: String,
    componentReading: String,
}

#[derive(Debug, Serialize, Deserialize)]
enum MeasureCode {
    SCSED,
    SCSEAA,
    SCSEPA,
    LER,
    PLSE,
    PDL,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum MeasureValueType {
    FLOAT(f32),
    TEXT(String),
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProbeResponse {
    probeId: String,
    eventId: String,
    messageType: String,
    eventTransmissionTime: u128,
    messageData: Vec<Message>,
    eventReceivedTime: u128,
}

#[derive(Debug, Serialize, Deserialize)]
struct ProbeValue {
    eventId: String,
    messageType: String,
    messageData: Vec<Message>,
    eventReceivedTime: u128,
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{http::StatusCode, test, App};

    async fn put_status(engine: LsmEngine) -> StatusCode {
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(engine))
                .service(update_probe),
        )
        .await;
        let request = test::TestRequest::put()
            .uri("/probe/p/event/e")
            .set_json(ProbePayload {
                probeId: "p".to_string(),
                eventId: "e".to_string(),
                messageType: "m".to_string(),
                eventTransmissionTime: 1,
                messageData: Vec::new(),
            })
            .to_request();
        test::call_service(&app, request).await.status()
    }

    #[actix_web::test]
    async fn confirms_only_saved_events() {
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        assert_eq!(put_status(engine.clone()).await, StatusCode::OK);
        assert!(engine.get("p".to_string()).await.unwrap().is_some());

        let broken = LsmEngine::with_unwritable_log(dir.path());
        assert_eq!(put_status(broken).await, StatusCode::INTERNAL_SERVER_ERROR);
    }
}
