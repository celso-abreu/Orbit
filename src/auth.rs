use axum::{
    extract::{FromRef, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::AppState;

/// Middleware de autenticação Bearer.
/// Aplica em todas as rotas exceto /health (que fica em router público separado).
/// Mas caso seja usado globalmente, libera /health.
pub async fn require_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    // Libera health mesmo se middleware for aplicado globalmente por engano
    if request.uri().path() == "/health" {
        return next.run(request).await;
    }

    let auth_header = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let expected = format!("Bearer {}", state.api_secret);

    // Comparação simples; para MVP timing-safe não é crítico, mas poderíamos usar `subtle`
    if auth_header == expected {
        next.run(request).await
    } else {
        tracing::warn!("unauthorized access attempt to {}", request.uri().path());
        (StatusCode::UNAUTHORIZED, Json(json!({"error":"unauthorized"}))).into_response()
    }
}

/// Extractor alternativo (caso handlers queiram usar `AuthenticatedUser` em vez de middleware).
/// Mantido para compatibilidade com planejamento §6.3.
#[allow(dead_code)]
pub struct AuthenticatedUser;

#[axum::async_trait]
impl<S> axum::extract::FromRequestParts<S> for AuthenticatedUser
where
    S: Send + Sync,
    AppState: axum::extract::FromRef<S>,
{
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let app_state = AppState::from_ref(state);
        let auth = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let expected = format!("Bearer {}", app_state.api_secret);
        if auth == expected {
            Ok(Self)
        } else {
            Err((StatusCode::UNAUTHORIZED, Json(json!({"error":"unauthorized"}))).into_response())
        }
    }
}
